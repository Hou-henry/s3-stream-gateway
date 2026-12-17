package gateway

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type transcodeJob struct {
	media *MediaRecord
	mode  string // "remux" or "h264"
	ak    string // kept strictly in memory for the job duration; never logged or persisted
	sk    string
}

type Transcoder struct {
	cfg     *Config
	s3f     *S3Factory
	db      *DB
	encoder string

	jobs chan transcodeJob
	mu   sync.Mutex
	busy map[string]bool
}

type rendition struct {
	Height   int
	BitrateK int
}

func NewTranscoder(cfg *Config, s3f *S3Factory, db *DB) *Transcoder {
	enc := detectH264Encoder()
	log.Printf("[gateway/transcoder] h264 encoder=%s concurrency=%d ffmpeg_threads=%d tmp=%s",
		enc, cfg.TranscodeConcurrency, cfg.FFmpegThreads, cfg.TranscodeTmpDir)

	t := &Transcoder{
		cfg:     cfg,
		s3f:     s3f,
		db:      db,
		encoder: enc,
		jobs:    make(chan transcodeJob, 128),
		busy:    make(map[string]bool),
	}
	for i := 0; i < cfg.TranscodeConcurrency; i++ {
		go t.worker(i + 1)
	}
	return t
}

func (t *Transcoder) EncoderName() string { return t.encoder }

func ModeSubDir(mode string) string {
	if mode == "remux" {
		return "cmaf_remux"
	}
	return "cmaf"
}

func NormalizeMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "remux", "copy":
		return "remux"
	default:
		return "h264"
	}
}

func CanRemuxSource(m *MediaRecord) bool {
	pf := strings.ToLower(m.PixFmt)
	is8Bit := pf == "" || pf == "yuv420p" || pf == "yuvj420p" || pf == "nv12"
	if !is8Bit {
		return false
	}
	vc := strings.ToLower(m.VideoCodec)
	return vc == "h264" || vc == "hevc" || vc == "h265"
}

func detectH264Encoder() string {
	for _, enc := range []string{"h264_nvenc", "h264_videotoolbox", "h264_vaapi", "h264_qsv", "libx264"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := exec.CommandContext(ctx, "ffmpeg",
			"-v", "error",
			"-f", "lavfi", "-i", "color=c=black:s=256x144:d=0.1",
			"-pix_fmt", "yuv420p",
			"-c:v", enc,
			"-f", "null", "-",
		).Run()
		cancel()
		if err == nil {
			return enc
		}
	}
	return "libx264"
}

func (t *Transcoder) Enqueue(media *MediaRecord, mode, ak, sk string) (bool, error) {
	mode = NormalizeMode(mode)
	if mode == "remux" && !CanRemuxSource(media) {
		return false, fmt.Errorf("source codec %q (%s) does not support lossless remux; use mode \"h264\" instead", media.VideoCodec, media.PixFmt)
	}

	busyKey := media.Bucket + ":" + media.ETag + ":" + mode
	t.mu.Lock()
	if t.busy[busyKey] {
		t.mu.Unlock()
		return false, nil
	}
	t.busy[busyKey] = true
	t.mu.Unlock()

	if err := t.db.UpdateCMAF(media.Bucket, media.ETag, "queued", mode, 0, media.DerivedBytes, 0, ""); err != nil {
		t.release(busyKey)
		return false, err
	}

	cp := *media
	select {
	case t.jobs <- transcodeJob{media: &cp, mode: mode, ak: ak, sk: sk}:
		return true, nil
	default:
		t.release(busyKey)
		_ = t.db.UpdateCMAF(media.Bucket, media.ETag, "failed", mode, 0, 0, 0, "transcode queue full")
		return false, fmt.Errorf("transcode queue is full")
	}
}

func (t *Transcoder) release(busyKey string) {
	t.mu.Lock()
	delete(t.busy, busyKey)
	t.mu.Unlock()
}

func (t *Transcoder) worker(id int) {
	for job := range t.jobs {
		busyKey := job.media.Bucket + ":" + job.media.ETag + ":" + job.mode
		log.Printf("[gateway/tc#%d] start mode=%s bucket=%s key=%s etag=%s",
			id, job.mode, job.media.Bucket, job.media.ObjectKey, job.media.ETag)

		bytesWritten, encSec, err := t.runJob(context.Background(), job)
		if err != nil {
			cleanErr := scrubPresignedURLs(err.Error())
			log.Printf("[gateway/tc#%d] FAILED bucket=%s key=%s: %s", id, job.media.Bucket, job.media.ObjectKey, cleanErr)
			_ = t.db.UpdateCMAF(job.media.Bucket, job.media.ETag, "failed", job.mode, 0, 0, encSec, cleanErr)
		} else {
			log.Printf("[gateway/tc#%d] DONE bucket=%s key=%s mode=%s encode=%.2fs bytes=%d",
				id, job.media.Bucket, job.media.ObjectKey, job.mode, encSec, bytesWritten)
			_ = t.db.UpdateCMAF(job.media.Bucket, job.media.ETag, "ready", job.mode, 100, bytesWritten, encSec, "")
		}
		t.release(busyKey)
	}
}

func (t *Transcoder) ExtractThumbnail(ctx context.Context, s3c *TenantS3, m *MediaRecord) error {
	thumbKey := fmt.Sprintf("%s/%s/thumb.jpg", t.cfg.DerivedPrefix, m.ETag)
	if s3c.Exists(ctx, m.Bucket, thumbKey) {
		return t.db.SetHasThumb(m.Bucket, m.ETag, true)
	}

	srcURL, err := s3c.PresignGet(ctx, m.Bucket, m.ObjectKey, 15*time.Minute, false)
	if err != nil {
		return err
	}

	tmpDir, err := os.MkdirTemp(t.cfg.TranscodeTmpDir, "s3gw-thumb-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	outPath := filepath.Join(tmpDir, "thumb.jpg")
	seekSec := 1.0
	if m.Duration > 10 {
		seekSec = math.Min(30, m.Duration*0.15)
	} else if m.Duration > 0 {
		seekSec = m.Duration * 0.25
	}

	tctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	cmd := exec.CommandContext(tctx, "ffmpeg",
		"-y", "-v", "error",
		"-ss", fmt.Sprintf("%.2f", seekSec),
		"-i", srcURL,
		"-frames:v", "1",
		"-vf", "scale=640:-2",
		"-q:v", "3",
		outPath,
	)
	if err := cmd.Run(); err != nil {
		cmd2 := exec.CommandContext(tctx, "ffmpeg",
			"-y", "-v", "error",
			"-i", srcURL,
			"-frames:v", "1",
			"-vf", "scale=640:-2",
			"-q:v", "3",
			outPath,
		)
		if err2 := cmd2.Run(); err2 != nil {
			return fmt.Errorf("thumbnail extraction failed")
		}
	}

	if err := s3c.PutFile(ctx, m.Bucket, thumbKey, "image/jpeg", outPath); err != nil {
		return err
	}
	return t.db.SetHasThumb(m.Bucket, m.ETag, true)
}

func (t *Transcoder) runJob(ctx context.Context, job transcodeJob) (int64, float64, error) {
	m := job.media
	_ = t.db.UpdateCMAF(m.Bucket, m.ETag, "running", job.mode, 1, 0, 0, "")

	s3c, err := t.s3f.ForCreds(ctx, job.ak, job.sk)
	if err != nil {
		return 0, 0, fmt.Errorf("init tenant S3 client: %w", err)
	}

	srcURL, err := s3c.PresignGet(ctx, m.Bucket, m.ObjectKey, 4*time.Hour, false)
	if err != nil {
		return 0, 0, fmt.Errorf("presign source: %w", err)
	}

	tmpDir, err := os.MkdirTemp(t.cfg.TranscodeTmpDir, "s3gw-cmaf-*")
	if err != nil {
		return 0, 0, err
	}
	defer os.RemoveAll(tmpDir)

	cmafDir := filepath.Join(tmpDir, "cmaf")
	subsDir := filepath.Join(tmpDir, "subs")
	_ = os.MkdirAll(cmafDir, 0o755)
	_ = os.MkdirAll(subsDir, 0o755)

	args := []string{
		"-y",
		"-v", "warning",
		"-progress", "pipe:1",
		"-nostats",
		"-i", srcURL,
	}

	isRemux := job.mode == "remux"
	renditions := buildH264Ladder(m)
	if !isRemux && len(renditions) == 1 && strings.ToLower(m.VideoCodec) == "h264" && CanRemuxSource(m) {
		// Low-res / single-rendition 8-bit H.264 automatically takes lossless remux fast path
		isRemux = true
	}

	segDuration := "2"
	isHEVC := strings.ToLower(m.VideoCodec) == "hevc" || strings.ToLower(m.VideoCodec) == "h265"
	if isRemux {
		args = append(args, "-map", "0:v:0", "-c:v", "copy")
		if isHEVC {
			args = append(args, "-tag:v", "hvc1")
		}
		segDuration = "4"
	} else {
		if len(renditions) == 1 {
			args = append(args,
				"-filter_complex", fmt.Sprintf("[0:v:0]scale=-2:%d,format=yuv420p[v0]", renditions[0].Height),
				"-map", "[v0]",
			)
		} else {
			var splits, filters []string
			for i, r := range renditions {
				splits = append(splits, fmt.Sprintf("[s%d]", i))
				filters = append(filters, fmt.Sprintf("[s%d]scale=-2:%d,format=yuv420p[v%d]", i, r.Height, i))
			}
			fc := fmt.Sprintf("[0:v:0]split=%d%s;%s", len(renditions), strings.Join(splits, ""), strings.Join(filters, ";"))
			args = append(args, "-filter_complex", fc)
			for i := range renditions {
				args = append(args, "-map", fmt.Sprintf("[v%d]", i))
			}
		}

		for i, r := range renditions {
			level := "4.0"
			if r.Height >= 1080 {
				level = "4.2"
			}
			args = append(args,
				fmt.Sprintf("-c:v:%d", i), t.encoder,
				fmt.Sprintf("-b:v:%d", i), fmt.Sprintf("%dk", r.BitrateK),
				fmt.Sprintf("-maxrate:v:%d", i), fmt.Sprintf("%dk", int(float64(r.BitrateK)*1.25)),
				fmt.Sprintf("-bufsize:v:%d", i), fmt.Sprintf("%dk", r.BitrateK*2),
				fmt.Sprintf("-g:v:%d", i), "48",
				fmt.Sprintf("-keyint_min:v:%d", i), "48",
				fmt.Sprintf("-sc_threshold:v:%d", i), "0",
				fmt.Sprintf("-force_key_frames:v:%d", i), "expr:gte(t,n_forced*2)",
			)
			if t.encoder == "libx264" {
				args = append(args,
					fmt.Sprintf("-preset:v:%d", i), "veryfast",
					fmt.Sprintf("-profile:v:%d", i), "high",
					fmt.Sprintf("-level:v:%d", i), level,
					fmt.Sprintf("-threads:v:%d", i), strconv.Itoa(t.cfg.FFmpegThreads),
				)
			}
		}
	}

	adaptationSets := "id=0,streams=v"
	if m.AudioCodec != "" {
		if isRemux && strings.ToLower(m.AudioCodec) == "aac" {
			args = append(args, "-map", "0:a:0", "-c:a", "copy")
		} else {
			args = append(args, "-map", "0:a:0", "-c:a", "aac", "-b:a", "128k", "-ac", "2", "-ar", "48000")
		}
		adaptationSets = "id=0,streams=v id=1,streams=a"
	}

	mpdPath := filepath.Join(cmafDir, "manifest.mpd")
	args = append(args,
		"-f", "dash",
		"-seg_duration", segDuration,
		"-use_template", "1",
		"-use_timeline", "1",
		"-init_seg_name", "init-stream$RepresentationID$.m4s",
		"-media_seg_name", "chunk-stream$RepresentationID$-$Number%05d$.m4s",
		"-hls_playlist", "1",
		"-hls_master_name", "master.m3u8",
		"-adaptation_sets", adaptationSets,
		mpdPath,
	)

	encodeStart := time.Now()
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, 0, err
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return 0, 0, fmt.Errorf("start ffmpeg: %w", err)
	}

	scanner := bufio.NewScanner(stdout)
	lastPct := 1
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "out_time_us=") && m.Duration > 0 {
			if us, err := strconv.ParseInt(strings.TrimPrefix(line, "out_time_us="), 10, 64); err == nil && us > 0 {
				pct := int((float64(us) / 1_000_000.0 / m.Duration) * 85.0)
				if pct > 85 {
					pct = 85
				}
				if pct > lastPct {
					lastPct = pct
					_ = t.db.UpdateCMAF(m.Bucket, m.ETag, "running", job.mode, pct, 0, round2(time.Since(encodeStart).Seconds()), "")
				}
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return 0, round2(time.Since(encodeStart).Seconds()), fmt.Errorf("ffmpeg failed: %v (%s)", err, trimTail(stderrBuf.String(), 320))
	}
	encodeSec := round2(time.Since(encodeStart).Seconds())

	if isRemux && isHEVC {
		normalizeHEVCManifests(cmafDir)
	}

	// Extract embedded text subtitles into {bucket}/.stream-media/{etag}/subs/
	for _, sub := range m.Subtitles {
		subKey := fmt.Sprintf("%s/%s/subs/sub_%d.vtt", t.cfg.DerivedPrefix, m.ETag, sub.Index)
		if s3c.Exists(ctx, m.Bucket, subKey) {
			continue
		}
		vttLocal := filepath.Join(subsDir, fmt.Sprintf("sub_%d.vtt", sub.Index))
		subCmd := exec.CommandContext(ctx, "ffmpeg", "-y", "-v", "error", "-i", srcURL,
			"-map", fmt.Sprintf("0:s:%d", sub.Index), "-c:s", "webvtt", vttLocal)
		if err := subCmd.Run(); err == nil {
			_ = s3c.PutFile(ctx, m.Bucket, subKey, "text/vtt; charset=utf-8", vttLocal)
		}
	}

	entries, err := os.ReadDir(cmafDir)
	if err != nil || len(entries) == 0 {
		return 0, encodeSec, fmt.Errorf("ffmpeg produced no CMAF outputs")
	}

	subDir := ModeSubDir(job.mode)
	s3Prefix := fmt.Sprintf("%s/%s/%s/", t.cfg.DerivedPrefix, m.ETag, subDir)
	_, _ = s3c.DeletePrefix(ctx, m.Bucket, s3Prefix)

	var segments, manifests []os.DirEntry
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		if strings.HasSuffix(ent.Name(), ".mpd") || strings.HasSuffix(ent.Name(), ".m3u8") {
			manifests = append(manifests, ent)
		} else {
			segments = append(segments, ent)
		}
	}

	// Upload segments BEFORE manifests for atomic readiness
	ordered := append(segments, manifests...)
	var totalBytes int64
	for i, ent := range ordered {
		name := ent.Name()
		localPath := filepath.Join(cmafDir, name)
		if info, err := os.Stat(localPath); err == nil {
			totalBytes += info.Size()
		}
		key := s3Prefix + name
		if err := s3c.PutFile(ctx, m.Bucket, key, mimeForDerived(name), localPath); err != nil {
			return totalBytes, encodeSec, fmt.Errorf("upload %s: %w", name, err)
		}
		pct := 85 + int(float64(i+1)/float64(len(ordered))*14.0)
		if pct > 99 {
			pct = 99
		}
		if pct > lastPct {
			lastPct = pct
			_ = t.db.UpdateCMAF(m.Bucket, m.ETag, "running", job.mode, pct, totalBytes, encodeSec, "")
		}
	}

	if !m.HasThumb {
		_ = t.ExtractThumbnail(ctx, s3c, m)
	}
	return totalBytes, encodeSec, nil
}

func buildH264Ladder(m *MediaRecord) []rendition {
	srcHeight := m.Height
	srcVideoKbps := 0
	if m.Bitrate > 0 {
		srcVideoKbps = int(m.Bitrate / 1000)
		if m.AudioCodec != "" && srcVideoKbps > 160 {
			srcVideoKbps -= 128
		}
		if srcVideoKbps < 120 {
			srcVideoKbps = 120
		}
	}
	capBr := func(preset int, factor float64) int {
		if srcVideoKbps <= 0 {
			return preset
		}
		lim := int(float64(srcVideoKbps) * factor)
		if lim < 120 {
			lim = 120
		}
		if lim < preset {
			return lim
		}
		return preset
	}

	if srcHeight >= 1080 && (srcVideoKbps == 0 || srcVideoKbps >= 1200) {
		return []rendition{
			{Height: 1080, BitrateK: capBr(4800, 1.05)},
			{Height: 720, BitrateK: capBr(2400, 0.55)},
		}
	}
	if srcHeight >= 720 && (srcVideoKbps == 0 || srcVideoKbps >= 700) {
		return []rendition{
			{Height: 720, BitrateK: capBr(2600, 1.05)},
			{Height: 480, BitrateK: capBr(1100, 0.50)},
		}
	}
	h := srcHeight
	if h <= 0 {
		h = 480
	}
	if h%2 != 0 {
		h--
	}
	if h < 144 {
		h = 144
	}
	return []rendition{{Height: h, BitrateK: capBr(1400, 1.05)}}
}

var (
	reBareMPDHevc = regexp.MustCompile(`codecs="(hvc1|hev1)"`)
	reBareHLSHevc = regexp.MustCompile(`CODECS="(hvc1|hev1)([,"])`)
	reQuerySecret = regexp.MustCompile(`\?[^\s"'<>]+`)
)

func normalizeHEVCManifests(cmafDir string) {
	mpdPath := filepath.Join(cmafDir, "manifest.mpd")
	if b, err := os.ReadFile(mpdPath); err == nil {
		_ = os.WriteFile(mpdPath, []byte(reBareMPDHevc.ReplaceAllString(string(b), `codecs="hvc1.1.6.L120.90"`)), 0o644)
	}
	m3u8Path := filepath.Join(cmafDir, "master.m3u8")
	if b, err := os.ReadFile(m3u8Path); err == nil {
		_ = os.WriteFile(m3u8Path, []byte(reBareHLSHevc.ReplaceAllString(string(b), `CODECS="hvc1.1.6.L120.90$2`)), 0o644)
	}
}

func scrubPresignedURLs(s string) string {
	return reQuerySecret.ReplaceAllString(s, "?<redacted>")
}

func trimTail(s string, max int) string {
	s = strings.TrimSpace(s)
	if len(s) > max {
		return s[len(s)-max:]
	}
	return s
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func mimeForDerived(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mpd":
		return "application/dash+xml"
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	case ".m4s", ".mp4":
		return "video/iso.segment"
	case ".vtt":
		return "text/vtt; charset=utf-8"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	default:
		return "application/octet-stream"
	}
}
