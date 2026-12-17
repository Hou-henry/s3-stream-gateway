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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type transcodeJob struct {
	media       *MediaRecord
	mode        string      // "remux", "h264", "h265"
	resolutions []string    // normalized resolution labels e.g. ["original","1080p","720p","360p"]
	renditions  []Rendition // resolved heights & bitrates
	ak          string      // strictly in-memory for job lifetime; never logged or stored
	sk          string
}

type Transcoder struct {
	cfg      *Config
	s3f      *S3Factory
	db       *DB
	encoders map[string]string // "h264" -> encoder, "h265" -> encoder

	jobs chan transcodeJob
	mu   sync.Mutex
	busy map[string]bool
}

func NewTranscoder(cfg *Config, s3f *S3Factory, db *DB) *Transcoder {
	encs := map[string]string{
		"h264": detectFirstEncoder([]string{"h264_nvenc", "h264_videotoolbox", "h264_vaapi", "h264_qsv", "libx264"}, "libx264"),
		"h265": detectFirstEncoder([]string{"hevc_nvenc", "hevc_videotoolbox", "hevc_vaapi", "hevc_qsv", "libx265"}, ""),
	}
	log.Printf("[gateway/transcoder] encoders h264=%s h265=%s concurrency=%d ffmpeg_threads=%d tmp=%s",
		encs["h264"], encs["h265"], cfg.TranscodeConcurrency, cfg.FFmpegThreads, cfg.TranscodeTmpDir)

	t := &Transcoder{
		cfg:      cfg,
		s3f:      s3f,
		db:       db,
		encoders: encs,
		jobs:     make(chan transcodeJob, 128),
		busy:     make(map[string]bool),
	}
	for i := 0; i < cfg.TranscodeConcurrency; i++ {
		go t.worker(i + 1)
	}
	return t
}

func (t *Transcoder) EncoderName() string { return t.encoders["h264"] }

func (t *Transcoder) Encoders() map[string]string {
	cp := make(map[string]string, len(t.encoders))
	for k, v := range t.encoders {
		cp[k] = v
	}
	return cp
}

func ModeSubDir(mode string) string {
	switch NormalizeMode(mode) {
	case "remux":
		return "cmaf_remux"
	case "h265":
		return "cmaf_h265"
	default:
		return "cmaf"
	}
}

func NormalizeMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "remux", "copy":
		return "remux"
	case "h265", "hevc":
		return "h265"
	default:
		return "h264"
	}
}

func IsValidMode(mode string) bool {
	if strings.TrimSpace(mode) == "" {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "h264", "avc", "h265", "hevc", "remux", "copy":
		return true
	default:
		return false
	}
}

// NormalizeResolutions validates & normalizes user-chosen resolutions from {original, 1080p, 720p, 360p}.
func NormalizeResolutions(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	seen := map[string]bool{}
	var out []string
	for _, r := range raw {
		v := strings.ToLower(strings.TrimSpace(r))
		switch v {
		case "original", "orig", "source", "原画":
			v = "original"
		case "1080p", "1080":
			v = "1080p"
		case "720p", "720":
			v = "720p"
		case "360p", "360":
			v = "360p"
		default:
			return nil, fmt.Errorf("unsupported resolution %q; allowed values: original, 1080p, 720p, 360p", r)
		}
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	order := map[string]int{"original": 0, "1080p": 1, "720p": 2, "360p": 3}
	sort.Slice(out, func(i, j int) bool { return order[out[i]] < order[out[j]] })
	return out, nil
}

// BuildCustomLadder resolves user-selected resolutions against the source video without ever upscaling,
// deduplicating equal heights (e.g. "original" + "1080p" on a 1080p video) and scaling bitrates by codec.
func BuildCustomLadder(m *MediaRecord, mode string, requested []string) ([]Rendition, []string, error) {
	mode = NormalizeMode(mode)
	norm, err := NormalizeResolutions(requested)
	if err != nil {
		return nil, nil, err
	}

	srcH := m.Height
	if srcH <= 0 {
		srcH = 720
	}
	if srcH%2 != 0 {
		srcH--
	}
	if srcH < 144 {
		srcH = 144
	}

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

	if mode == "remux" {
		if len(norm) > 0 && (len(norm) != 1 || norm[0] != "original") {
			return nil, nil, fmt.Errorf("remux mode only supports \"original\" resolution; use mode \"h264\" or \"h265\" for multi-resolution scaling")
		}
		br := srcVideoKbps
		if br <= 0 {
			br = 2400
		}
		return []Rendition{{Label: "original", Height: srcH, BitrateK: br}}, []string{"original"}, nil
	}

	// Smart default ladder when caller omits resolutions
	if len(norm) == 0 {
		if srcH >= 1080 && (srcVideoKbps == 0 || srcVideoKbps >= 1200) {
			norm = []string{"1080p", "720p"}
		} else if srcH >= 720 && (srcVideoKbps == 0 || srcVideoKbps >= 700) {
			norm = []string{"720p", "360p"}
		} else {
			norm = []string{"original"}
		}
	}

	// Codec efficiency multiplier: H.265 saves ~35% bitrate vs H.264
	codecScale := 1.0
	if mode == "h265" {
		codecScale = 0.65
	}

	calcBitrate := func(label string, h int) int {
		var baseH264 int
		var srcFactor float64
		var minFloor int
		switch label {
		case "360p":
			baseH264, srcFactor, minFloor = 700, 0.28, 150
		case "720p":
			baseH264, srcFactor, minFloor = 2400, 0.60, 220
			if srcH <= 720 {
				srcFactor = 1.05
			}
		case "1080p":
			baseH264, srcFactor, minFloor = 4800, 1.05, 350
		default: // original
			switch {
			case h >= 2160:
				baseH264, srcFactor, minFloor = 10000, 1.05, 800
			case h >= 1440:
				baseH264, srcFactor, minFloor = 7000, 1.05, 500
			case h >= 1080:
				baseH264, srcFactor, minFloor = 4800, 1.05, 350
			case h >= 720:
				baseH264, srcFactor, minFloor = 2600, 1.05, 220
			default:
				baseH264, srcFactor, minFloor = 1400, 1.05, 150
			}
		}

		preset := int(float64(baseH264) * codecScale)
		if preset < minFloor {
			preset = minFloor
		}
		if srcVideoKbps <= 0 {
			return preset
		}
		limit := int(float64(srcVideoKbps) * srcFactor * codecScale)
		if limit < minFloor {
			limit = minFloor
		}
		if limit < preset {
			return limit
		}
		return preset
	}

	heightForLabel := map[string]int{
		"original": srcH,
		"1080p":    1080,
		"720p":     720,
		"360p":     360,
	}

	usedHeight := map[int]bool{}
	var renditions []Rendition
	for _, lbl := range norm {
		targetH := heightForLabel[lbl]
		// Never upscale above source height
		if lbl != "original" && targetH > srcH {
			continue
		}
		if usedHeight[targetH] {
			continue
		}
		usedHeight[targetH] = true
		renditions = append(renditions, Rendition{
			Label:    lbl,
			Height:   targetH,
			BitrateK: calcBitrate(lbl, targetH),
		})
	}

	// If every requested resolution was higher than source (e.g. requesting 1080p on a 512p video),
	// safely fall back to native source height ("original") instead of failing or upscaling.
	if len(renditions) == 0 {
		renditions = append(renditions, Rendition{
			Label:    "original",
			Height:   srcH,
			BitrateK: calcBitrate("original", srcH),
		})
	}

	sort.Slice(renditions, func(i, j int) bool { return renditions[i].Height > renditions[j].Height })
	labels := make([]string, 0, len(renditions))
	for _, r := range renditions {
		labels = append(labels, r.Label)
	}
	return renditions, labels, nil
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

func canRemuxSingleOriginal(m *MediaRecord, mode string, renditions []Rendition) bool {
	if len(renditions) != 1 || renditions[0].Label != "original" {
		return false
	}
	if !CanRemuxSource(m) {
		return false
	}
	vc := strings.ToLower(m.VideoCodec)
	switch mode {
	case "remux":
		return true
	case "h264":
		return vc == "h264"
	case "h265":
		return vc == "hevc" || vc == "h265"
	default:
		return false
	}
}

func detectFirstEncoder(candidates []string, fallback string) string {
	for _, enc := range candidates {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		args := []string{
			"-v", "error",
			"-f", "lavfi", "-i", "color=c=black:s=256x144:d=0.1",
			"-pix_fmt", "yuv420p",
			"-c:v", enc,
		}
		if enc == "libx265" {
			args = append(args, "-preset", "ultrafast")
		}
		args = append(args, "-f", "null", "-")
		err := exec.CommandContext(ctx, "ffmpeg", args...).Run()
		cancel()
		if err == nil {
			return enc
		}
	}
	return fallback
}

func (t *Transcoder) Enqueue(media *MediaRecord, mode string, resolutions []string, ak, sk string) (bool, []string, []Rendition, error) {
	mode = NormalizeMode(mode)
	if mode == "remux" && !CanRemuxSource(media) {
		return false, nil, nil, fmt.Errorf("source codec %q (%s) does not support lossless remux; use mode \"h264\" or \"h265\" instead", media.VideoCodec, media.PixFmt)
	}
	if mode != "remux" && t.encoders[mode] == "" {
		return false, nil, nil, fmt.Errorf("encoder for %s is not available in local ffmpeg", mode)
	}

	renditions, resolvedLabels, err := BuildCustomLadder(media, mode, resolutions)
	if err != nil {
		return false, nil, nil, err
	}

	busyKey := media.Bucket + ":" + media.ETag + ":" + mode
	t.mu.Lock()
	if t.busy[busyKey] {
		t.mu.Unlock()
		return false, resolvedLabels, renditions, nil
	}
	t.busy[busyKey] = true
	t.mu.Unlock()

	enc := t.encoders[mode]
	if mode == "remux" {
		enc = "copy (remux)"
	}

	if _, err := t.db.UpdateStreamState(media.Bucket, media.ETag, StreamState{
		Mode:        mode,
		Status:      "queued",
		Progress:    0,
		Encoder:     enc,
		Resolutions: resolvedLabels,
		Renditions:  renditions,
	}); err != nil {
		t.release(busyKey)
		return false, nil, nil, err
	}

	cp := *media
	select {
	case t.jobs <- transcodeJob{
		media:       &cp,
		mode:        mode,
		resolutions: resolvedLabels,
		renditions:  renditions,
		ak:          ak,
		sk:          sk,
	}:
		return true, resolvedLabels, renditions, nil
	default:
		t.release(busyKey)
		_, _ = t.db.UpdateStreamState(media.Bucket, media.ETag, StreamState{
			Mode:        mode,
			Status:      "failed",
			Encoder:     enc,
			Resolutions: resolvedLabels,
			Renditions:  renditions,
			Error:       "transcode queue full",
		})
		return false, nil, nil, fmt.Errorf("transcode queue is full")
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
		log.Printf("[gateway/tc#%d] start mode=%s resolutions=%v bucket=%s key=%s etag=%s",
			id, job.mode, job.resolutions, job.media.Bucket, job.media.ObjectKey, job.media.ETag)

		usedEnc, bytesWritten, encSec, err := t.runJob(context.Background(), job)
		if err != nil {
			cleanErr := scrubPresignedURLs(err.Error())
			log.Printf("[gateway/tc#%d] FAILED mode=%s bucket=%s key=%s: %s", id, job.mode, job.media.Bucket, job.media.ObjectKey, cleanErr)
			_, _ = t.db.UpdateStreamState(job.media.Bucket, job.media.ETag, StreamState{
				Mode:        job.mode,
				Status:      "failed",
				Encoder:     usedEnc,
				Resolutions: job.resolutions,
				Renditions:  job.renditions,
				EncodeSec:   encSec,
				Error:       cleanErr,
			})
		} else {
			log.Printf("[gateway/tc#%d] DONE mode=%s resolutions=%v bucket=%s key=%s encode=%.2fs bytes=%d",
				id, job.mode, job.resolutions, job.media.Bucket, job.media.ObjectKey, encSec, bytesWritten)
			_, _ = t.db.UpdateStreamState(job.media.Bucket, job.media.ETag, StreamState{
				Mode:         job.mode,
				Status:       "ready",
				Progress:     100,
				Encoder:      usedEnc,
				Resolutions:  job.resolutions,
				Renditions:   job.renditions,
				DerivedBytes: bytesWritten,
				EncodeSec:    encSec,
			})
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

func (t *Transcoder) runJob(ctx context.Context, job transcodeJob) (string, int64, float64, error) {
	m := job.media
	isRemux := canRemuxSingleOriginal(m, job.mode, job.renditions)
	usedEnc := t.encoders[job.mode]
	if isRemux {
		usedEnc = "copy (remux)"
	}

	_, _ = t.db.UpdateStreamState(m.Bucket, m.ETag, StreamState{
		Mode:        job.mode,
		Status:      "running",
		Progress:    1,
		Encoder:     usedEnc,
		Resolutions: job.resolutions,
		Renditions:  job.renditions,
	})

	s3c, err := t.s3f.ForCreds(ctx, job.ak, job.sk)
	if err != nil {
		return usedEnc, 0, 0, fmt.Errorf("init tenant S3 client: %w", err)
	}

	srcURL, err := s3c.PresignGet(ctx, m.Bucket, m.ObjectKey, 4*time.Hour, false)
	if err != nil {
		return usedEnc, 0, 0, fmt.Errorf("presign source: %w", err)
	}

	tmpDir, err := os.MkdirTemp(t.cfg.TranscodeTmpDir, "s3gw-cmaf-*")
	if err != nil {
		return usedEnc, 0, 0, err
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

	segDuration := "2"
	srcIsHEVC := strings.ToLower(m.VideoCodec) == "hevc" || strings.ToLower(m.VideoCodec) == "h265"
	if isRemux {
		args = append(args, "-map", "0:v:0", "-c:v", "copy")
		if srcIsHEVC {
			args = append(args, "-tag:v", "hvc1")
		}
		segDuration = "4"
	} else {
		if len(job.renditions) == 1 {
			args = append(args,
				"-filter_complex", fmt.Sprintf("[0:v:0]scale=-2:%d,format=yuv420p[v0]", job.renditions[0].Height),
				"-map", "[v0]",
			)
		} else {
			var splits, filters []string
			for i, r := range job.renditions {
				splits = append(splits, fmt.Sprintf("[s%d]", i))
				filters = append(filters, fmt.Sprintf("[s%d]scale=-2:%d,format=yuv420p[v%d]", i, r.Height, i))
			}
			fc := fmt.Sprintf("[0:v:0]split=%d%s;%s", len(job.renditions), strings.Join(splits, ""), strings.Join(filters, ";"))
			args = append(args, "-filter_complex", fc)
			for i := range job.renditions {
				args = append(args, "-map", fmt.Sprintf("[v%d]", i))
			}
		}

		for i, r := range job.renditions {
			args = append(args, t.buildEncoderArgs(i, job.mode, usedEnc, r)...)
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
		return usedEnc, 0, 0, err
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return usedEnc, 0, 0, fmt.Errorf("start ffmpeg: %w", err)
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
					_, _ = t.db.UpdateStreamState(m.Bucket, m.ETag, StreamState{
						Mode:        job.mode,
						Status:      "running",
						Progress:    pct,
						Encoder:     usedEnc,
						Resolutions: job.resolutions,
						Renditions:  job.renditions,
						EncodeSec:   round2(time.Since(encodeStart).Seconds()),
					})
				}
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return usedEnc, 0, round2(time.Since(encodeStart).Seconds()), fmt.Errorf("ffmpeg %s failed: %v (%s)", job.mode, err, trimTail(stderrBuf.String(), 320))
	}
	encodeSec := round2(time.Since(encodeStart).Seconds())

	if job.mode == "h265" || (isRemux && srcIsHEVC) {
		normalizeHEVCManifests(cmafDir)
	}

	// Extract embedded text subtitles (shared across all codec modes)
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
		return usedEnc, 0, encodeSec, fmt.Errorf("ffmpeg produced no CMAF outputs")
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
			return usedEnc, totalBytes, encodeSec, fmt.Errorf("upload %s: %w", name, err)
		}
		pct := 85 + int(float64(i+1)/float64(len(ordered))*14.0)
		if pct > 99 {
			pct = 99
		}
		if pct > lastPct {
			lastPct = pct
			_, _ = t.db.UpdateStreamState(m.Bucket, m.ETag, StreamState{
				Mode:         job.mode,
				Status:       "running",
				Progress:     pct,
				Encoder:      usedEnc,
				Resolutions:  job.resolutions,
				Renditions:   job.renditions,
				DerivedBytes: totalBytes,
				EncodeSec:    encodeSec,
			})
		}
	}

	if !m.HasThumb {
		_ = t.ExtractThumbnail(ctx, s3c, m)
	}
	return usedEnc, totalBytes, encodeSec, nil
}

func (t *Transcoder) buildEncoderArgs(idx int, mode, encoder string, r Rendition) []string {
	args := []string{
		fmt.Sprintf("-c:v:%d", idx), encoder,
		fmt.Sprintf("-b:v:%d", idx), fmt.Sprintf("%dk", r.BitrateK),
		fmt.Sprintf("-maxrate:v:%d", idx), fmt.Sprintf("%dk", int(float64(r.BitrateK)*1.25)),
		fmt.Sprintf("-bufsize:v:%d", idx), fmt.Sprintf("%dk", r.BitrateK*2),
		fmt.Sprintf("-g:v:%d", idx), "48",
		fmt.Sprintf("-keyint_min:v:%d", idx), "48",
		fmt.Sprintf("-force_key_frames:v:%d", idx), "expr:gte(t,n_forced*2)",
		fmt.Sprintf("-threads:v:%d", idx), strconv.Itoa(t.cfg.FFmpegThreads),
	}

	switch mode {
	case "h264":
		level := "4.0"
		if r.Height >= 1080 {
			level = "4.2"
		}
		args = append(args, fmt.Sprintf("-sc_threshold:v:%d", idx), "0")
		switch encoder {
		case "libx264":
			args = append(args,
				fmt.Sprintf("-preset:v:%d", idx), "veryfast",
				fmt.Sprintf("-profile:v:%d", idx), "high",
				fmt.Sprintf("-level:v:%d", idx), level,
			)
		case "h264_nvenc":
			args = append(args,
				fmt.Sprintf("-preset:v:%d", idx), "p4",
				fmt.Sprintf("-profile:v:%d", idx), "high",
				fmt.Sprintf("-level:v:%d", idx), level,
			)
		case "h264_videotoolbox":
			args = append(args, fmt.Sprintf("-profile:v:%d", idx), "high")
		}

	case "h265":
		args = append(args, fmt.Sprintf("-tag:v:%d", idx), "hvc1")
		switch encoder {
		case "libx265":
			x265Params := fmt.Sprintf("keyint=48:min-keyint=48:scenecut=0:pools=%d:log-level=error", t.cfg.FFmpegThreads)
			args = append(args,
				fmt.Sprintf("-preset:v:%d", idx), "veryfast",
				fmt.Sprintf("-x265-params:v:%d", idx), x265Params,
			)
		case "hevc_nvenc":
			args = append(args, fmt.Sprintf("-preset:v:%d", idx), "p4")
		case "hevc_videotoolbox":
			args = append(args, fmt.Sprintf("-profile:v:%d", idx), "main")
		}
	}
	return args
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
