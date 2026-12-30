package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"s3-stream-gateway/internal/probe"
)

// tailBuffer is a bounded writer that retains only the last max bytes written (prevents OOM from noisy ffmpeg stderr).
type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func newTailBuffer(max int) *tailBuffer {
	if max <= 0 {
		max = 64 << 10
	}
	return &tailBuffer{max: max}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if n >= b.max {
		b.buf = append(b.buf[:0], p[n-b.max:]...)
		return n, nil
	}
	if len(b.buf)+n > b.max {
		drop := len(b.buf) + n - b.max
		copy(b.buf, b.buf[drop:])
		b.buf = b.buf[:len(b.buf)-drop]
	}
	b.buf = append(b.buf, p...)
	return n, nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

type Transcoder struct {
	cfg      *Config
	s3f      *S3Factory
	db       Store
	tokens   *TokenCodec
	encoders map[string]string // "h264" -> encoder, "h265" -> encoder

	notifyCh   chan struct{}
	wg         sync.WaitGroup
	activeJobs atomic.Int32
	draining   atomic.Bool
}

func NewTranscoder(cfg *Config, s3f *S3Factory, db Store, tokens *TokenCodec) *Transcoder {
	encs := map[string]string{}
	if cfg.Role != "api" {
		encs["h264"] = detectFirstEncoder([]string{"h264_nvenc", "h264_videotoolbox", "h264_vaapi", "h264_qsv", "libx264"}, "libx264")
		encs["h265"] = detectFirstEncoder([]string{"hevc_nvenc", "hevc_videotoolbox", "hevc_vaapi", "hevc_qsv", "libx265"}, "")
		log.Printf("[gateway/transcoder] role=%s node=%s encoders h264=%s h265=%s concurrency=%d ffmpeg_threads=%d lease=%s tmp=%s",
			cfg.Role, cfg.NodeID, encs["h264"], encs["h265"], cfg.TranscodeConcurrency, cfg.FFmpegThreads, cfg.JobLeaseDuration, cfg.TranscodeTmpDir)
	} else {
		log.Printf("[gateway/transcoder] role=api node=%s dispatch=db-queue(%s)", cfg.Role, db.Backend())
	}

	return &Transcoder{
		cfg:      cfg,
		s3f:      s3f,
		db:       db,
		tokens:   tokens,
		encoders: encs,
		notifyCh: make(chan struct{}, 16),
	}
}

func (t *Transcoder) StartWorkers(ctx context.Context) {
	if t.cfg.Role == "api" {
		return
	}
	// Run one immediate reclaim sweep on startup for expired leases from dead workers
	if req, fail, err := t.db.ReclaimExpiredJobs(context.Background()); err == nil && (req > 0 || fail > 0) {
		log.Printf("[gateway/reclaim] startup sweep requeued=%d failed=%d", req, fail)
	}

	t.wg.Add(1)
	go t.reclaimLoop(ctx)

	for i := 0; i < t.cfg.TranscodeConcurrency; i++ {
		t.wg.Add(1)
		go t.workerLoop(ctx, i+1)
	}
}

func (t *Transcoder) WaitDrain(timeout time.Duration) error {
	t.draining.Store(true)
	done := make(chan struct{})
	go func() {
		t.wg.Wait()
		close(done)
	}()
	if timeout <= 0 {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("worker drain timed out after %s with %d active jobs", timeout, t.activeJobs.Load())
	}
}

func (t *Transcoder) ActiveJobs() int { return int(t.activeJobs.Load()) }
func (t *Transcoder) IsDraining() bool { return t.draining.Load() }

func (t *Transcoder) WorkerHealthHandler() http.Handler {
	mux := http.NewServeMux()
	h := func(w http.ResponseWriter, r *http.Request) {
		dbOK := t.db.Ping(r.Context()) == nil
		qStats, _ := t.db.QueueStats(r.Context())
		draining := t.draining.Load()
		code := http.StatusOK
		status := "ok"
		if !dbOK {
			code = http.StatusServiceUnavailable
			status = "db_unavailable"
		} else if draining {
			code = http.StatusServiceUnavailable
			status = "draining"
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":                status,
			"service":               "s3-stream-gateway",
			"version":               "3.2",
			"role":                  t.cfg.Role,
			"node_id":               t.cfg.NodeID,
			"db_backend":            t.db.Backend(),
			"db_ok":                 dbOK,
			"draining":              draining,
			"active_jobs":           t.activeJobs.Load(),
			"transcode_concurrency": t.cfg.TranscodeConcurrency,
			"ffmpeg_threads":        t.cfg.FFmpegThreads,
			"encoders":              t.Encoders(),
			"queue":                 qStats,
		})
	}
	mux.HandleFunc("GET /healthz", h)
	mux.HandleFunc("GET /api/health", h)
	if !t.cfg.MetricsDisabled {
		mux.HandleFunc("GET /metrics", defaultMetrics.Handler(t.db, t))
	}
	return mux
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

// Enqueue persists a transcode job into the shared Store (PG or SQLite) with ephemeral AES-256-GCM credentials.
// Deduplication is enforced atomically via transcode_jobs.active_key across all API nodes.
func (t *Transcoder) Enqueue(ctx context.Context, media *MediaRecord, mode string, resolutions []string, ak, sk string) (started bool, jobID string, resolvedLabels []string, renditions []Rendition, err error) {
	mode = NormalizeMode(mode)
	if mode == "remux" && !CanRemuxSource(media) {
		return false, "", nil, nil, fmt.Errorf("source codec %q (%s) does not support lossless remux; use mode \"h264\" or \"h265\" instead", media.VideoCodec, media.PixFmt)
	}
	// In single-node ("all") mode, check local encoder right away; in split "api" mode, workers handle encoding.
	if t.cfg.Role != "api" && mode != "remux" && t.encoders[mode] == "" {
		return false, "", nil, nil, fmt.Errorf("encoder for %s is not available in local ffmpeg", mode)
	}

	renditions, resolvedLabels, err = BuildCustomLadder(media, mode, resolutions)
	if err != nil {
		return false, "", nil, nil, err
	}

	credCipher, err := t.tokens.SealJobCred(JobCredPayload{
		AK:     ak,
		SK:     sk,
		Bucket: media.Bucket,
		Exp:    time.Now().Add(t.cfg.JobCredTTL).Unix(),
	})
	if err != nil {
		return false, "", nil, nil, fmt.Errorf("seal ephemeral job credentials: %w", err)
	}

	encHint := t.encoders[mode]
	if mode == "remux" {
		encHint = "copy (remux)"
	}

	jobRec := &TranscodeJobRecord{
		ID:          NewJobID(),
		Bucket:      media.Bucket,
		ObjectKey:   media.ObjectKey,
		ETag:        media.ETag,
		Mode:        mode,
		Resolutions: resolvedLabels,
		Renditions:  renditions,
		Encoder:     encHint,
		MaxAttempts: t.cfg.JobMaxAttempts,
		CredCipher:  credCipher,
	}

	enqueued, existing, err := t.db.EnqueueJob(ctx, jobRec)
	if err != nil {
		return false, "", nil, nil, err
	}
	if !enqueued {
		if existing != nil {
			return false, existing.ID, existing.Resolutions, existing.Renditions, nil
		}
		return false, "", resolvedLabels, renditions, nil
	}

	defaultMetrics.IncTranscode(mode, "enqueued")
	_, _ = t.db.UpdateStreamState(media.Bucket, media.ETag, StreamState{
		Mode:        mode,
		Status:      "queued",
		Progress:    0,
		Encoder:     encHint,
		Resolutions: resolvedLabels,
		Renditions:  renditions,
	})

	// Wake local worker immediately in --role=all mode
	select {
	case t.notifyCh <- struct{}{}:
	default:
	}

	return true, jobRec.ID, resolvedLabels, renditions, nil
}

func (t *Transcoder) reclaimLoop(ctx context.Context) {
	defer t.wg.Done()
	interval := t.cfg.JobLeaseDuration / 3
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			req, fail, err := t.db.ReclaimExpiredJobs(rctx)
			cancel()
			if err != nil {
				log.Printf("[gateway/reclaim] error: %v", err)
			} else if req > 0 || fail > 0 {
				log.Printf("[gateway/reclaim] expired leases processed requeued=%d failed=%d", req, fail)
			}
		}
	}
}

func (t *Transcoder) workerLoop(ctx context.Context, slot int) {
	defer t.wg.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		job, err := t.db.ClaimNextJob(claimCtx, t.cfg.NodeID, t.cfg.JobLeaseDuration)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[gateway/wk#%d] claim error: %v", slot, err)
			t.sleepOrStop(ctx, t.cfg.JobPollInterval)
			continue
		}
		if job == nil {
			t.sleepOrStop(ctx, t.cfg.JobPollInterval)
			continue
		}

		t.executeClaimedJob(slot, job)
	}
}

func (t *Transcoder) sleepOrStop(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-t.notifyCh:
	case <-timer.C:
	}
}

func (t *Transcoder) executeClaimedJob(slot int, job *TranscodeJobRecord) {
	t.activeJobs.Add(1)
	defer t.activeJobs.Add(-1)

	log.Printf("[gateway/wk#%d node=%s] claimed job=%s attempt=%d/%d mode=%s resolutions=%v bucket=%s key=%s",
		slot, t.cfg.NodeID, job.ID, job.Attempt, job.MaxAttempts, job.Mode, job.Resolutions, sanitizeLogValue(job.Bucket), sanitizeLogValue(job.ObjectKey))

	// Decrypt ephemeral credentials strictly in memory
	creds, credErr := t.tokens.OpenJobCred(job.CredCipher)
	if credErr != nil {
		msg := "failed to decrypt ephemeral job credentials: " + credErr.Error()
		log.Printf("[gateway/wk#%d] FAILED job=%s: %s", slot, job.ID, msg)
		_, _ = t.db.FailJob(context.Background(), job.ID, t.cfg.NodeID, job.Attempt, job.Encoder, 0, msg, false, 0)
		defaultMetrics.IncTranscode(job.Mode, "failed")
		_, _ = t.db.UpdateStreamState(job.Bucket, job.ETag, StreamState{
			Mode: job.Mode, Status: "failed", Encoder: job.Encoder, WorkerID: t.cfg.NodeID,
			Resolutions: job.Resolutions, Renditions: job.Renditions, Error: msg,
		})
		return
	}

	media, err := t.db.Get(job.Bucket, job.ObjectKey)
	if err != nil {
		media = &MediaRecord{
			ID:        MakeMediaID(job.Bucket, job.ObjectKey),
			Bucket:    job.Bucket,
			ObjectKey: job.ObjectKey,
			ETag:      job.ETag,
		}
	}
	oldRev := ""
	hadPrevReady := false
	if media.Streams != nil {
		if prev, ok := media.Streams[job.Mode]; ok {
			oldRev = prev.Rev
			hadPrevReady = prev.Status == "ready" || prev.Rev != ""
		}
	}

	// Independent job execution timeout (decoupled from SIGTERM DrainTimeout so long videos can complete)
	execBound := t.cfg.JobExecTimeout
	if execBound <= 0 {
		execBound = 4 * time.Hour
	}
	jobCtx, cancelJob := context.WithTimeout(context.Background(), execBound)
	defer cancelJob()

	var (
		progMu          sync.Mutex
		curProgress     = 1
		curEncSec       = 0.0
		curEncoder      = t.encoders[job.Mode]
		fencedOut       atomic.Bool
		lastHeartbeatOK atomic.Int64
	)
	lastHeartbeatOK.Store(time.Now().UnixNano())
	if job.Mode == "remux" {
		curEncoder = "copy (remux)"
	}

	// Background heartbeat + fencing loop (renews lease every JobHeartbeatInterval)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(t.cfg.JobHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				progMu.Lock()
				p, sec, enc := curProgress, curEncSec, curEncoder
				progMu.Unlock()

				hctx, hcancel := context.WithTimeout(context.Background(), 12*time.Second)
				owned, herr := t.db.HeartbeatJob(hctx, job.ID, t.cfg.NodeID, job.Attempt, t.cfg.JobLeaseDuration, p, sec, enc)
				hcancel()
				if herr != nil {
					log.Printf("[gateway/wk#%d] heartbeat error job=%s: %v", slot, job.ID, herr)
					if time.Since(time.Unix(0, lastHeartbeatOK.Load())) >= t.cfg.JobLeaseDuration {
						log.Printf("[gateway/wk#%d] HEARTBEAT LOST > lease (%s) job=%s; self-fencing and aborting ffmpeg", slot, t.cfg.JobLeaseDuration, job.ID)
						fencedOut.Store(true)
						cancelJob()
						return
					}
					continue
				}
				if !owned {
					log.Printf("[gateway/wk#%d] LOST LEASE / CANCELLED job=%s; aborting ffmpeg", slot, job.ID)
					fencedOut.Store(true)
					cancelJob()
					return
				}
				lastHeartbeatOK.Store(time.Now().UnixNano())
			}
		}
	}()

	onProgress := func(pct int, encSec float64, usedEnc string) {
		progMu.Lock()
		if pct > curProgress {
			curProgress = pct
		}
		curEncSec = encSec
		if usedEnc != "" {
			curEncoder = usedEnc
		}
		progMu.Unlock()

		_, _ = t.db.UpdateStreamState(job.Bucket, job.ETag, StreamState{
			Mode:        job.Mode,
			Status:      "running",
			Progress:    pct,
			Rev:         oldRev,
			Encoder:     usedEnc,
			WorkerID:    t.cfg.NodeID,
			Resolutions: job.Resolutions,
			Renditions:  job.Renditions,
			EncodeSec:   encSec,
		})
	}

	usedEnc, newRev, bytesWritten, encSec, runErr := t.runJob(jobCtx, job, media, creds.AK, creds.SK, onProgress)
	cancelJob()
	<-hbDone

	cleanupRev := func(rev string, timeout time.Duration) {
		if rev == "" {
			return
		}
		cctx, ccancel := context.WithTimeout(context.Background(), timeout)
		defer ccancel()
		if cs3, cerr := t.s3f.ForCreds(cctx, creds.AK, creds.SK); cerr == nil {
			prefix := fmt.Sprintf("%s/%s/%s/", t.cfg.DerivedPrefix, job.ETag, StreamSubPath(job.Mode, rev))
			_, _ = cs3.DeletePrefix(cctx, job.Bucket, prefix)
		}
	}

	// If we lost lease or job was cancelled by DELETE /api/derived, clean up only our unpublished rev and do not overwrite DB state!
	if fencedOut.Load() {
		defaultMetrics.IncTranscode(job.Mode, "fenced")
		cleanupRev(newRev, 60*time.Second)
		return
	}

	if runErr != nil {
		cleanupRev(newRev, 60*time.Second)
		cleanErr := scrubPresignedURLs(runErr.Error())
		retryable := isRetryableJobError(runErr)
		requeued, _ := t.db.FailJob(context.Background(), job.ID, t.cfg.NodeID, job.Attempt, usedEnc, encSec, cleanErr, retryable, 5*time.Second)
		if requeued {
			defaultMetrics.IncTranscode(job.Mode, "requeued")
			log.Printf("[gateway/wk#%d] RETRY scheduled job=%s attempt=%d/%d mode=%s: %s",
				slot, job.ID, job.Attempt, job.MaxAttempts, job.Mode, cleanErr)
			_, _ = t.db.UpdateStreamState(job.Bucket, job.ETag, StreamState{
				Mode: job.Mode, Status: "queued", Progress: 0, Rev: oldRev, Encoder: usedEnc,
				Resolutions: job.Resolutions, Renditions: job.Renditions, EncodeSec: encSec, Error: cleanErr,
			})
		} else {
			defaultMetrics.IncTranscode(job.Mode, "failed")
			log.Printf("[gateway/wk#%d] FAILED job=%s mode=%s bucket=%s key=%s: %s",
				slot, job.ID, job.Mode, sanitizeLogValue(job.Bucket), sanitizeLogValue(job.ObjectKey), cleanErr)
			_, _ = t.db.UpdateStreamState(job.Bucket, job.ETag, StreamState{
				Mode: job.Mode, Status: "failed", Rev: oldRev, Encoder: usedEnc, WorkerID: t.cfg.NodeID,
				Resolutions: job.Resolutions, Renditions: job.Renditions, EncodeSec: encSec, Error: cleanErr,
			})
		}
		return
	}

	completed, compErr := t.db.CompleteJob(context.Background(), job.ID, t.cfg.NodeID, job.Attempt, usedEnc, bytesWritten, encSec)
	if compErr != nil || !completed {
		defaultMetrics.IncTranscode(job.Mode, "fenced")
		log.Printf("[gateway/wk#%d node=%s] fenced at CompleteJob job=%s attempt=%d completed=%v err=%v; cleaning up unpublished rev=%s",
			slot, t.cfg.NodeID, job.ID, job.Attempt, completed, compErr, newRev)
		cleanupRev(newRev, 60*time.Second)
		return
	}

	defaultMetrics.IncTranscode(job.Mode, "completed")
	log.Printf("[gateway/wk#%d node=%s] DONE job=%s mode=%s rev=%s resolutions=%v bucket=%s key=%s encode=%.2fs bytes=%d",
		slot, t.cfg.NodeID, job.ID, job.Mode, newRev, job.Resolutions, sanitizeLogValue(job.Bucket), sanitizeLogValue(job.ObjectKey), encSec, bytesWritten)

	_, _ = t.db.UpdateStreamState(job.Bucket, job.ETag, StreamState{
		Mode:         job.Mode,
		Status:       "ready",
		Progress:     100,
		Rev:          newRev,
		Encoder:      usedEnc,
		WorkerID:     t.cfg.NodeID,
		Resolutions:  job.Resolutions,
		Renditions:   job.Renditions,
		DerivedBytes: bytesWritten,
		EncodeSec:    encSec,
	})

	// Delayed blue/green GC: wait OldRevGCDelay (default 10m = 2x 300s manifest cache TTL) before deleting
	// the previous revision so active viewers holding cached manifests never hit 404 during switchover.
	if oldRev != "" && oldRev != newRev {
		t.scheduleDelayedCleanup(func() { cleanupRev(oldRev, 10*time.Minute) })
	} else if oldRev == "" && hadPrevReady {
		akCopy, skCopy, bCopy, eCopy, mCopy := creds.AK, creds.SK, job.Bucket, job.ETag, job.Mode
		t.scheduleDelayedCleanup(func() { t.cleanupLegacyRootObjects(akCopy, skCopy, bCopy, eCopy, mCopy) })
	}
}

func (t *Transcoder) scheduleDelayedCleanup(fn func()) {
	delay := t.cfg.OldRevGCDelay
	if delay <= 0 {
		delay = 10 * time.Minute
	}
	go func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		<-timer.C
		if t.draining.Load() {
			return
		}
		fn()
	}()
}

func (t *Transcoder) cleanupLegacyRootObjects(ak, sk, bucket, etag, mode string) {
	cctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	s3c, err := t.s3f.ForCreds(cctx, ak, sk)
	if err != nil {
		return
	}
	basePrefix := fmt.Sprintf("%s/%s/%s/", t.cfg.DerivedPrefix, etag, ModeSubDir(mode))
	_, rootKeys, err := s3c.ListSubDirs(cctx, bucket, basePrefix)
	if err != nil {
		return
	}
	for _, k := range rootKeys {
		_ = s3c.DeleteObject(cctx, bucket, k)
	}
}

func isRetryableJobError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrInvalidToken) || errors.Is(err, ErrExpiredToken) {
		return false
	}
	s := strings.ToLower(err.Error())
	for _, fatal := range []string{
		"access denied", "403", "nosuchbucket", "nosuchkey", "not found",
		"not available in local ffmpeg", "does not support", "unsupported resolution",
		"etag changed",
	} {
		if strings.Contains(s, fatal) {
			return false
		}
	}
	return true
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
		"-protocol_whitelist", probe.AllowedInputProtocols,
		"-format_whitelist", probe.AllowedInputFormats,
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
			"-protocol_whitelist", probe.AllowedInputProtocols,
			"-format_whitelist", probe.AllowedInputFormats,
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

func (t *Transcoder) runJob(ctx context.Context, job *TranscodeJobRecord, m *MediaRecord, ak, sk string, onProgress func(pct int, encSec float64, usedEnc string)) (string, string, int64, float64, error) {
	isRemux := canRemuxSingleOriginal(m, job.Mode, job.Renditions)
	usedEnc := t.encoders[job.Mode]
	if isRemux {
		usedEnc = "copy (remux)"
	} else if usedEnc == "" {
		return "", "", 0, 0, fmt.Errorf("encoder for %s is not available in local ffmpeg", job.Mode)
	}

	onProgress(1, 0, usedEnc)

	s3c, err := t.s3f.ForCreds(ctx, ak, sk)
	if err != nil {
		return usedEnc, "", 0, 0, fmt.Errorf("init tenant S3 client: %w", err)
	}

	// Verify source ETag still matches the enqueued job before encoding (prevents publishing overwritten content under an old ETag)
	if headBefore, herr := s3c.HeadObject(ctx, m.Bucket, m.ObjectKey); herr != nil {
		return usedEnc, "", 0, 0, fmt.Errorf("verify source object before encode: %w", herr)
	} else if job.ETag != "" && headBefore.ETag != "" && headBefore.ETag != job.ETag {
		return usedEnc, "", 0, 0, fmt.Errorf("source object etag changed before encode (want %s got %s)", job.ETag, headBefore.ETag)
	}

	srcURL, err := s3c.PresignGet(ctx, m.Bucket, m.ObjectKey, 4*time.Hour, false)
	if err != nil {
		return usedEnc, "", 0, 0, fmt.Errorf("presign source: %w", err)
	}

	tmpDir, err := os.MkdirTemp(t.cfg.TranscodeTmpDir, "s3gw-cmaf-*")
	if err != nil {
		return usedEnc, "", 0, 0, err
	}
	defer os.RemoveAll(tmpDir)

	cmafDir := filepath.Join(tmpDir, "cmaf")
	subsDir := filepath.Join(tmpDir, "subs")
	_ = os.MkdirAll(cmafDir, 0o755)
	_ = os.MkdirAll(subsDir, 0o755)

	args := []string{
		"-y",
		"-v", "warning",
		"-protocol_whitelist", probe.AllowedInputProtocols,
		"-format_whitelist", probe.AllowedInputFormats,
		"-progress", "pipe:1",
		"-nostats",
		"-threads", strconv.Itoa(t.cfg.FFmpegThreads),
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
		if len(job.Renditions) == 1 {
			args = append(args,
				"-filter_complex", fmt.Sprintf("[0:v:0]scale=-2:%d,format=yuv420p[v0]", job.Renditions[0].Height),
				"-map", "[v0]",
			)
		} else {
			var splits, filters []string
			for i, r := range job.Renditions {
				splits = append(splits, fmt.Sprintf("[s%d]", i))
				filters = append(filters, fmt.Sprintf("[s%d]scale=-2:%d,format=yuv420p[v%d]", i, r.Height, i))
			}
			fc := fmt.Sprintf("[0:v:0]split=%d%s;%s", len(job.Renditions), strings.Join(splits, ""), strings.Join(filters, ";"))
			args = append(args, "-filter_complex", fc)
			for i := range job.Renditions {
				args = append(args, "-map", fmt.Sprintf("[v%d]", i))
			}
		}

		for i, r := range job.Renditions {
			args = append(args, t.buildEncoderArgs(i, job.Mode, usedEnc, r)...)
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
	// Run ffmpeg at lower scheduling priority (nice +10) so the Go worker heartbeat & /healthz
	// goroutines are never CPU-starved inside a systemd CPUQuota cgroup.
	var cmd *exec.Cmd
	if niceBin, nerr := exec.LookPath("nice"); nerr == nil {
		niceArgs := append([]string{"-n", "10", "ffmpeg"}, args...)
		cmd = exec.CommandContext(ctx, niceBin, niceArgs...)
	} else {
		cmd = exec.CommandContext(ctx, "ffmpeg", args...)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return usedEnc, "", 0, 0, err
	}
	stderrBuf := newTailBuffer(64 << 10)
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		return usedEnc, "", 0, 0, fmt.Errorf("start ffmpeg: %w", err)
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
					onProgress(pct, round2(time.Since(encodeStart).Seconds()), usedEnc)
				}
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return usedEnc, "", 0, round2(time.Since(encodeStart).Seconds()), fmt.Errorf("ffmpeg %s failed: %v (%s)", job.Mode, err, trimTail(stderrBuf.String(), 320))
	}
	encodeSec := round2(time.Since(encodeStart).Seconds())

	if job.Mode == "h265" || (isRemux && srcIsHEVC) {
		normalizeHEVCManifests(cmafDir)
	}
	normalizeHLSManifests(cmafDir)

	// Single-pass multi-track WebVTT subtitle extraction (avoids re-reading full source N times)
	var missingSubs []probe.SubtitleTrack
	for _, sub := range m.Subtitles {
		subKey := fmt.Sprintf("%s/%s/subs/sub_%d.vtt", t.cfg.DerivedPrefix, m.ETag, sub.Index)
		if !s3c.Exists(ctx, m.Bucket, subKey) {
			missingSubs = append(missingSubs, sub)
		}
	}
	if len(missingSubs) > 0 {
		subArgs := []string{
			"-y", "-v", "error",
			"-protocol_whitelist", probe.AllowedInputProtocols,
			"-format_whitelist", probe.AllowedInputFormats,
			"-i", srcURL,
		}
		for _, sub := range missingSubs {
			vttLocal := filepath.Join(subsDir, fmt.Sprintf("sub_%d.vtt", sub.Index))
			subArgs = append(subArgs, "-map", fmt.Sprintf("0:s:%d", sub.Index), "-c:s", "webvtt", vttLocal)
		}
		if err := exec.CommandContext(ctx, "ffmpeg", subArgs...).Run(); err == nil {
			for _, sub := range missingSubs {
				vttLocal := filepath.Join(subsDir, fmt.Sprintf("sub_%d.vtt", sub.Index))
				subKey := fmt.Sprintf("%s/%s/subs/sub_%d.vtt", t.cfg.DerivedPrefix, m.ETag, sub.Index)
				_ = s3c.PutFile(ctx, m.Bucket, subKey, "text/vtt; charset=utf-8", vttLocal)
			}
		}
	}

	// Re-check source ETag right before publishing derived assets
	if headAfter, herr := s3c.HeadObject(ctx, m.Bucket, m.ObjectKey); herr == nil && job.ETag != "" && headAfter.ETag != "" && headAfter.ETag != job.ETag {
		return usedEnc, "", 0, encodeSec, fmt.Errorf("source object etag changed during transcode (want %s got %s)", job.ETag, headAfter.ETag)
	}

	entries, err := os.ReadDir(cmafDir)
	if err != nil || len(entries) == 0 {
		return usedEnc, "", 0, encodeSec, fmt.Errorf("ffmpeg produced no CMAF outputs")
	}

	// Immutable versioned publishing: write to a fresh revision subdir without deleting the live revision first.
	// This prevents partial failures from breaking live playback and avoids colliding with 1-year immutable .m4s caches.
	newRev := NewRevID()
	s3Prefix := fmt.Sprintf("%s/%s/%s/", t.cfg.DerivedPrefix, m.ETag, StreamSubPath(job.Mode, newRev))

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
		if ctx.Err() != nil {
			return usedEnc, newRev, totalBytes, encodeSec, ctx.Err()
		}
		name := ent.Name()
		localPath := filepath.Join(cmafDir, name)
		if info, err := os.Stat(localPath); err == nil {
			totalBytes += info.Size()
		}
		key := s3Prefix + name
		if err := s3c.PutFile(ctx, m.Bucket, key, mimeForDerived(name), localPath); err != nil {
			return usedEnc, newRev, totalBytes, encodeSec, fmt.Errorf("upload %s: %w", name, err)
		}
		pct := 85 + int(float64(i+1)/float64(len(ordered))*14.0)
		if pct > 99 {
			pct = 99
		}
		if pct > lastPct {
			lastPct = pct
			onProgress(pct, encodeSec, usedEnc)
		}
	}

	if !m.HasThumb {
		_ = t.ExtractThumbnail(ctx, s3c, m)
	}
	return usedEnc, newRev, totalBytes, encodeSec, nil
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
	reBareMPDHevc     = regexp.MustCompile(`codecs="(hvc1|hev1)"`)
	reBareHLSHevc     = regexp.MustCompile(`CODECS="(hvc1|hev1)([,"])`)
	reHLSVersionBelow = regexp.MustCompile(`(?m)^#EXT-X-VERSION:[1-6][ \t]*$`)
	reQuerySecret     = regexp.MustCompile(`\?[^\s"'<>]+`)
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

// normalizeHLSManifests aligns FFmpeg's CMAF HLS playlists with RFC 8216 & Apple HLS Authoring Spec
// (Safari / AVFoundation):
//   - master.m3u8: adds #EXT-X-INDEPENDENT-SEGMENTS and pairs DEFAULT=YES with AUTOSELECT=YES on #EXT-X-MEDIA.
//   - media playlists (*.m3u8): upgrades #EXT-X-VERSION to 7 when fMP4 #EXT-X-MAP is present and ensures
//     #EXT-X-PLAYLIST-TYPE:VOD is declared.
// Safe to call repeatedly (idempotent).
func normalizeHLSManifests(cmafDir string) {
	entries, err := os.ReadDir(cmafDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() || !strings.EqualFold(filepath.Ext(e.Name()), ".m3u8") {
			continue
		}
		p := filepath.Join(cmafDir, e.Name())
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		orig := string(b)
		var out string
		if strings.EqualFold(e.Name(), "master.m3u8") {
			out = normalizeMasterHLS(orig)
		} else {
			out = normalizeMediaHLS(orig)
		}
		if out != orig {
			_ = os.WriteFile(p, []byte(out), 0o644)
		}
	}
}

func normalizeMasterHLS(content string) string {
	s := strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(s, "\n")
	hasIndep := false
	for i, line := range lines {
		if strings.TrimSpace(line) == "#EXT-X-INDEPENDENT-SEGMENTS" {
			hasIndep = true
		}
		if strings.HasPrefix(line, "#EXT-X-MEDIA:") && strings.Contains(line, "DEFAULT=YES") && !strings.Contains(line, "AUTOSELECT=") {
			lines[i] = strings.Replace(line, "DEFAULT=YES", "DEFAULT=YES,AUTOSELECT=YES", 1)
		}
	}
	if !hasIndep {
		lines = insertHLSTagAfterHeader(lines, "#EXT-X-INDEPENDENT-SEGMENTS")
	}
	return strings.Join(lines, "\n")
}

func normalizeMediaHLS(content string) string {
	s := strings.ReplaceAll(content, "\r\n", "\n")
	hasMap := strings.Contains(s, "#EXT-X-MAP:")
	if hasMap {
		if reHLSVersionBelow.MatchString(s) {
			s = reHLSVersionBelow.ReplaceAllString(s, "#EXT-X-VERSION:7")
		} else if !strings.Contains(s, "#EXT-X-VERSION:") {
			lines := insertHLSTagAfterHeader(strings.Split(s, "\n"), "#EXT-X-VERSION:7")
			s = strings.Join(lines, "\n")
		}
	}
	if !strings.Contains(s, "#EXT-X-PLAYLIST-TYPE:") {
		lines := insertHLSTagAfterHeader(strings.Split(s, "\n"), "#EXT-X-PLAYLIST-TYPE:VOD")
		s = strings.Join(lines, "\n")
	}
	return s
}

func insertHLSTagAfterHeader(lines []string, tag string) []string {
	insertIdx := -1
	for i, line := range lines {
		if strings.HasPrefix(line, "#EXT-X-VERSION:") {
			insertIdx = i + 1
			break
		}
	}
	if insertIdx < 0 {
		for i, line := range lines {
			if strings.TrimSpace(line) == "#EXTM3U" {
				insertIdx = i + 1
				break
			}
		}
	}
	if insertIdx < 0 {
		return append([]string{tag}, lines...)
	}
	out := make([]string, 0, len(lines)+1)
	out = append(out, lines[:insertIdx]...)
	out = append(out, tag)
	out = append(out, lines[insertIdx:]...)
	return out
}

func scrubPresignedURLs(s string) string {
	return reQuerySecret.ReplaceAllString(s, "?<redacted>")
}

func trimTail(s string, max int) string {
	s = strings.TrimSpace(s)
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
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
		return "video/mp4"
	case ".vtt":
		return "text/vtt; charset=utf-8"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	default:
		return "application/octet-stream"
	}
}
