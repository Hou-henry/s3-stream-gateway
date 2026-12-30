package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"s3-stream-gateway/internal/probe"
)

const maxJSONBodyBytes = 64 << 10 // 64 KiB

type Server struct {
	cfg     *Config
	s3f     *S3Factory
	db      Store
	tc      *Transcoder
	tokens  *TokenCodec
	metrics *Metrics
	limiter *akRateLimiter

	thumbSem      chan struct{}
	thumbMu       sync.Mutex
	thumbInFlight map[string]bool

	probeSem      chan struct{}
	probeNegMu    sync.Mutex
	probeNegCache map[string]time.Time
	probeNegTTL   time.Duration
	probeFunc     func(ctx context.Context, mediaURL, objectKey string) (*probe.Result, error)
}

func NewServer(cfg *Config, s3f *S3Factory, db Store, tc *Transcoder, tokens *TokenCodec) *Server {
	tcConc := 2
	probeConc := 4
	probeNegTTL := 60 * time.Second
	var rl *akRateLimiter
	if cfg != nil {
		if cfg.ThumbConcurrency > 0 {
			tcConc = cfg.ThumbConcurrency
		}
		if cfg.ProbeConcurrency > 0 {
			probeConc = cfg.ProbeConcurrency
		}
		if cfg.ProbeNegCacheTTL > 0 {
			probeNegTTL = cfg.ProbeNegCacheTTL
		}
		if cfg.RateLimitRPS > 0 {
			rl = newAKRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst)
		}
	}
	return &Server{
		cfg:           cfg,
		s3f:           s3f,
		db:            db,
		tc:            tc,
		tokens:        tokens,
		metrics:       defaultMetrics,
		limiter:       rl,
		thumbSem:      make(chan struct{}, tcConc),
		thumbInFlight: make(map[string]bool),
		probeSem:      make(chan struct{}, probeConc),
		probeNegCache: make(map[string]time.Time),
		probeNegTTL:   probeNegTTL,
		probeFunc:     probe.ProbeURL,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Online interactive API documentation & OpenAPI 3.0.3 spec (toggleable via DOCS_ENABLED)
	if s.cfg == nil || !s.cfg.DocsDisabled {
		mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" {
				writeErr(w, http.StatusNotFound, "route not found; see GET /docs")
				return
			}
			http.Redirect(w, r, "/docs", http.StatusFound)
		})
		mux.HandleFunc("GET /docs", s.handleDocsHTML)
		mux.HandleFunc("GET /docs/shaka-player.compiled.js", s.handleShakaJS)
		mux.HandleFunc("GET /openapi.json", s.handleOpenAPIJSON)
	}

	// Public health & Prometheus / OpenMetrics endpoints
	mux.HandleFunc("GET /api/health", s.handleHealth)
	if s.cfg == nil || !s.cfg.MetricsDisabled {
		mux.HandleFunc("GET /metrics", s.metrics.Handler(s.db, s.tc))
	}

	// Business backend management APIs (require X-S3-Access-Key & X-S3-Secret-Key)
	mux.HandleFunc("POST /api/play", s.handlePlay)
	mux.HandleFunc("POST /api/transcode", s.handleTranscode)
	mux.HandleFunc("POST /api/transcode/status", s.handleTranscodeStatus)
	mux.HandleFunc("DELETE /api/derived", s.handleDeleteDerived)
	mux.HandleFunc("POST /api/progress", s.handleSaveProgress)

	// End-user stateless playback data plane (AES-256-GCM encrypted token; NO AK/SK headers needed)
	mux.HandleFunc("GET /api/p/{token}/{path...}", s.handlePlayProxy)
	mux.HandleFunc("HEAD /api/p/{token}/{path...}", s.handlePlayProxy)

	var origins []string
	logEnabled := true
	if s.cfg != nil {
		origins = s.cfg.CORSAllowedOrigins
		logEnabled = !s.cfg.AccessLogDisabled
	}
	return withRecovery(withObservability(s.metrics, logEnabled, nil, withCORS(origins, mux)))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	dbOK := true
	var qStats JobQueueStats
	backend := "none"
	if s.db != nil {
		backend = s.db.Backend()
		if err := s.db.Ping(r.Context()); err != nil {
			dbOK = false
		} else {
			qStats, _ = s.db.QueueStats(r.Context())
		}
	}
	code := http.StatusOK
	status := "ok"
	if !dbOK {
		code = http.StatusServiceUnavailable
		status = "db_unavailable"
	}
	var encName string
	var encs map[string]string
	if s.tc != nil {
		encName = s.tc.EncoderName()
		encs = s.tc.Encoders()
	}
	payload := map[string]any{
		"status":                status,
		"service":               "s3-stream-gateway",
		"version":               "3.2",
		"role":                  s.cfg.Role,
		"node_id":               s.cfg.NodeID,
		"db_backend":            backend,
		"db_ok":                 dbOK,
		"queue":                 qStats,
		"derived_prefix":        s.cfg.DerivedPrefix,
		"encoder":               encName,
		"encoders":              encs,
		"supported_modes":       []string{"remux", "h264", "h265"},
		"supported_resolutions": []string{"original", "1080p", "720p", "360p"},
		"transcode_concurrency": s.cfg.TranscodeConcurrency,
		"ffmpeg_threads":        s.cfg.FFmpegThreads,
	}
	if !s.cfg.DocsDisabled {
		payload["docs_url"] = s.baseURL(r) + "/docs"
		payload["openapi_url"] = s.baseURL(r) + "/openapi.json"
	}
	if s.cfg.HealthExposeDetails {
		if s.s3f != nil {
			payload["s3_endpoint"] = s.s3f.ActiveEndpoint()
		}
		payload["s3_public_endpoint"] = s.cfg.S3PublicEndpoint
	}
	writeJSON(w, code, payload)
}

func (s *Server) extractTenant(r *http.Request) (ak, sk string, cli *TenantS3, ok bool, status int, msg string) {
	ak = strings.TrimSpace(r.Header.Get("X-S3-Access-Key"))
	sk = strings.TrimSpace(r.Header.Get("X-S3-Secret-Key"))
	if ak == "" || sk == "" {
		return "", "", nil, false, http.StatusUnauthorized, "missing X-S3-Access-Key or X-S3-Secret-Key header"
	}
	if s.limiter != nil && !s.limiter.Allow(ak) {
		if s.metrics != nil {
			s.metrics.rateLimitReject.Add(1)
		}
		return "", "", nil, false, http.StatusTooManyRequests, "rate limit exceeded for access key; please retry later"
	}
	c, err := s.s3f.ForCreds(r.Context(), ak, sk)
	if err != nil {
		return "", "", nil, false, http.StatusInternalServerError, "failed to initialize S3 client"
	}
	return ak, sk, c, true, http.StatusOK, ""
}

func (s *Server) validateObjectInput(bucket, key string) (string, string, error) {
	bucket = strings.TrimSpace(bucket)
	key = strings.TrimPrefix(strings.TrimSpace(key), "/")
	if bucket == "" || key == "" {
		return "", "", fmt.Errorf("bucket and object_key are required")
	}
	if strings.Contains(bucket, "/") || strings.Contains(bucket, "..") || strings.Contains(key, "..") {
		return "", "", fmt.Errorf("invalid bucket or object_key")
	}
	if strings.HasPrefix(key, s.cfg.DerivedPrefix+"/") {
		return "", "", fmt.Errorf("cannot operate on internal derived object under %s/", s.cfg.DerivedPrefix)
	}
	return bucket, key, nil
}

// ensureIndexed verifies tenant S3 permission via HeadObject and lazily probes on first access or ETag change.
func (s *Server) ensureIndexed(ctx context.Context, s3c *TenantS3, bucket, key, ak, sk string) (*MediaRecord, int, string) {
	info, err := s3c.HeadObject(ctx, bucket, key)
	if err != nil {
		code, msg := ClassifyS3Error(err)
		return nil, code, msg
	}

	existing, err := s.db.Get(bucket, key)
	if err == nil && existing.ETag == info.ETag && existing.SizeBytes == info.Size {
		if existing.Streams == nil {
			existing.Streams = map[string]StreamState{}
		}
		// Backfill any derived streams that already exist in S3 (e.g., after DB rebuild)
		for _, mode := range []string{"h264", "h265", "remux"} {
			if st, ok := existing.Streams[mode]; ok && st.Status == "ready" {
				continue
			}
			if rev, ok := s.findReadyRev(ctx, s3c, bucket, info.ETag, mode); ok {
				st := existing.Streams[mode]
				st.Mode = mode
				st.Status = "ready"
				st.Progress = 100
				st.Rev = rev
				if smap, uerr := s.db.UpdateStreamState(bucket, info.ETag, st); uerr == nil {
					existing.Streams = smap
					existing.CMAFStatus = "ready"
					if existing.CMAFMode == "" {
						existing.CMAFMode = mode
					}
					existing.CMAFProgress = 100
				}
			}
		}
		if !existing.HasThumb && existing.VideoCodec != "" {
			if s3c.Exists(ctx, bucket, fmt.Sprintf("%s/%s/thumb.jpg", s.cfg.DerivedPrefix, existing.ETag)) {
				existing.HasThumb = true
				_ = s.db.SetHasThumb(bucket, existing.ETag, true)
			}
		}
		return existing, http.StatusOK, ""
	}

	// Lazy Range ffprobe bounded by semaphore + short negative cache (prevents DoS on corrupt/non-media objects)
	negKey := bucket + "|" + key + "|" + info.ETag
	var pr *probe.Result
	var probeErr error

	if s.isProbeNegCached(negKey) {
		if s.metrics != nil {
			s.metrics.IncProbe("neg_cache")
		}
		probeErr = errors.New("probe recently failed (negative cache)")
		pr = &probe.Result{Subtitles: []probe.SubtitleTrack{}}
	} else {
		probeURL, err := s3c.PresignGet(ctx, bucket, key, 15*time.Minute, false)
		if err != nil {
			return nil, http.StatusBadGateway, "failed to presign object for probe"
		}
		waitTimer := time.NewTimer(3 * time.Second)
		select {
		case s.probeSem <- struct{}{}:
			waitTimer.Stop()
		case <-ctx.Done():
			waitTimer.Stop()
			return nil, http.StatusRequestTimeout, "request cancelled while waiting for probe slot"
		case <-waitTimer.C:
			if s.metrics != nil {
				s.metrics.IncProbe("rejected")
			}
			return nil, http.StatusServiceUnavailable, "media probe capacity busy; please retry"
		}

		if s.metrics != nil {
			s.metrics.probeInFlight.Add(1)
		}
		pr, probeErr = s.probeFunc(ctx, probeURL, key)
		if s.metrics != nil {
			s.metrics.probeInFlight.Add(-1)
		}
		<-s.probeSem

		if probeErr != nil {
			if s.metrics != nil {
				s.metrics.IncProbe("error")
			}
			s.setProbeNegCache(negKey)
			log.Printf("[gateway/probe] warning bucket=%s key=%s: %s", sanitizeLogValue(bucket), sanitizeLogValue(key), scrubPresignedURLs(probeErr.Error()))
			pr = &probe.Result{Subtitles: []probe.SubtitleTrack{}}
		} else if s.metrics != nil {
			s.metrics.IncProbe("ok")
		}
	}

	streams := map[string]StreamState{}
	cmafStatus := "none"
	cmafMode := ""
	cmafProgress := 0
	for _, mode := range []string{"h264", "h265", "remux"} {
		if rev, ok := s.findReadyRev(ctx, s3c, bucket, info.ETag, mode); ok {
			streams[mode] = StreamState{
				Mode:     mode,
				Status:   "ready",
				Progress: 100,
				Rev:      rev,
			}
			cmafStatus = "ready"
			cmafProgress = 100
			if cmafMode == "" {
				cmafMode = mode
			}
		}
	}
	hasThumb := s3c.Exists(ctx, bucket, fmt.Sprintf("%s/%s/thumb.jpg", s.cfg.DerivedPrefix, info.ETag))

	rec := &MediaRecord{
		ID:            MakeMediaID(bucket, key),
		Bucket:        bucket,
		ObjectKey:     key,
		ETag:          info.ETag,
		SizeBytes:     info.Size,
		ContentType:   info.ContentType,
		LastModified:  info.LastModified,
		Duration:      pr.Duration,
		Width:         pr.Width,
		Height:        pr.Height,
		VideoCodec:    pr.VideoCodec,
		AudioCodec:    pr.AudioCodec,
		PixFmt:        pr.PixFmt,
		Bitrate:       pr.Bitrate,
		CanDirectPlay: pr.CanDirectPlay,
		Subtitles:     pr.Subtitles,
		HasThumb:      hasThumb,
		CMAFStatus:    cmafStatus,
		CMAFMode:      cmafMode,
		CMAFProgress:  cmafProgress,
		Streams:       streams,
	}

	// Do NOT permanently cache empty/failed probe metadata; only persist when ffprobe succeeded.
	if probeErr == nil {
		if err := s.db.Upsert(rec); err != nil {
			return nil, http.StatusInternalServerError, "failed to save media metadata"
		}
	}

	if !hasThumb && rec.VideoCodec != "" && s.tc != nil {
		s.scheduleThumbnail(rec, ak, sk)
	}

	return rec, http.StatusOK, ""
}

func (s *Server) scheduleThumbnail(rec *MediaRecord, ak, sk string) {
	dedupKey := rec.Bucket + "|" + rec.ETag
	s.thumbMu.Lock()
	if s.thumbInFlight[dedupKey] {
		s.thumbMu.Unlock()
		return
	}
	select {
	case s.thumbSem <- struct{}{}:
		s.thumbInFlight[dedupKey] = true
		s.thumbMu.Unlock()
	default:
		// Concurrency limit reached; skip background thumbnail rather than starving API CPU
		s.thumbMu.Unlock()
		return
	}

	cp := *rec
	go func(mediaCopy MediaRecord, keyA, keyS string) {
		defer func() {
			s.thumbMu.Lock()
			delete(s.thumbInFlight, dedupKey)
			s.thumbMu.Unlock()
			<-s.thumbSem
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		bgS3, err := s.s3f.ForCreds(bgCtx, keyA, keyS)
		if err != nil {
			return
		}
		if err := s.tc.ExtractThumbnail(bgCtx, bgS3, &mediaCopy); err != nil {
			log.Printf("[gateway/thumb] warning bucket=%s etag=%s: %s", sanitizeLogValue(mediaCopy.Bucket), sanitizeLogValue(mediaCopy.ETag), scrubPresignedURLs(err.Error()))
		}
	}(cp, ak, sk)
}

func (s *Server) isProbeNegCached(key string) bool {
	now := time.Now()
	s.probeNegMu.Lock()
	defer s.probeNegMu.Unlock()
	exp, ok := s.probeNegCache[key]
	if !ok {
		return false
	}
	if now.After(exp) {
		delete(s.probeNegCache, key)
		return false
	}
	return true
}

func (s *Server) setProbeNegCache(key string) {
	now := time.Now()
	s.probeNegMu.Lock()
	defer s.probeNegMu.Unlock()
	if len(s.probeNegCache) > 2048 {
		for k, exp := range s.probeNegCache {
			if now.After(exp) {
				delete(s.probeNegCache, k)
			}
		}
	}
	s.probeNegCache[key] = now.Add(s.probeNegTTL)
}

// findReadyRev discovers versioned ({mode}/{rev}/manifest.mpd) or legacy ({mode}/manifest.mpd) outputs
// using a single Delimiter="/" listing (never paginating thousands of .m4s segment objects).
func (s *Server) findReadyRev(ctx context.Context, s3c *TenantS3, bucket, etag, mode string) (string, bool) {
	basePrefix := fmt.Sprintf("%s/%s/%s/", s.cfg.DerivedPrefix, etag, ModeSubDir(mode))
	subDirs, rootKeys, err := s3c.ListSubDirs(ctx, bucket, basePrefix)
	if err == nil {
		bestRev := ""
		var bestMod time.Time
		foundVersioned := false
		for _, cp := range subDirs {
			rev := strings.Trim(strings.TrimPrefix(cp, basePrefix), "/")
			if rev == "" || strings.Contains(rev, "/") {
				continue
			}
			if info, herr := s3c.HeadObject(ctx, bucket, cp+"manifest.mpd"); herr == nil {
				if !foundVersioned || info.LastModified.After(bestMod) {
					bestRev = rev
					bestMod = info.LastModified
					foundVersioned = true
				}
			}
		}
		if foundVersioned {
			return bestRev, true
		}
		for _, k := range rootKeys {
			if strings.TrimPrefix(k, basePrefix) == "manifest.mpd" {
				return "", true
			}
		}
		return "", false
	}
	// Fallback if ListSubDirs failed: probe legacy manifest path directly
	if s3c.Exists(ctx, bucket, basePrefix+"manifest.mpd") {
		return "", true
	}
	return "", false
}

func (s *Server) handlePlay(w http.ResponseWriter, r *http.Request) {
	ak, sk, s3c, ok, st, msg := s.extractTenant(r)
	if !ok {
		writeErr(w, st, msg)
		return
	}

	var req struct {
		Bucket    string `json:"bucket"`
		ObjectKey string `json:"object_key"`
		Codec     string `json:"codec"`     // optional: h264 | h265 | remux
		ViewerID  string `json:"viewer_id"` // optional per-end-user resume tracking
		TTLSec    int    `json:"ttl_sec"`   // optional token & presign TTL (60..86400)
	}
	if status, msg := decodeJSONBody(w, r, &req); status != 0 {
		writeErr(w, status, msg)
		return
	}
	bucket, key, err := s.validateObjectInput(req.Bucket, req.ObjectKey)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !IsValidMode(req.Codec) {
		writeErr(w, http.StatusBadRequest, "unsupported codec; allowed values: h264, h265, remux")
		return
	}

	rec, code, errMsg := s.ensureIndexed(r.Context(), s3c, bucket, key, ak, sk)
	if code != http.StatusOK {
		writeErr(w, code, errMsg)
		return
	}

	ttl := s.cfg.S3PresignTTL
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	maxTTL := s.cfg.MaxPlayTTL
	if maxTTL <= 0 {
		maxTTL = 4 * time.Hour
	}
	if req.TTLSec >= 60 {
		reqTTL := time.Duration(req.TTLSec) * time.Second
		if reqTTL > maxTTL {
			reqTTL = maxTTL
		}
		ttl = reqTTL
	}
	if ttl > maxTTL {
		ttl = maxTTL
	}
	expAt := time.Now().Add(ttl).UTC()

	directURL, err := s3c.PresignGet(r.Context(), bucket, key, ttl, true)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to presign direct URL")
		return
	}

	token, err := s.tokens.Seal(PlayTokenPayload{
		AK:     ak,
		SK:     sk,
		Bucket: bucket,
		ETag:   rec.ETag,
		Exp:    expAt.Unix(),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to generate play token")
		return
	}

	base := s.baseURL(r)
	var thumbURL string
	if rec.HasThumb {
		thumbURL = fmt.Sprintf("%s/api/p/%s/thumb.jpg", base, token)
	}

	type playStreamResp struct {
		Mode         string      `json:"mode"`
		Status       string      `json:"status"`
		Rev          string      `json:"rev,omitempty"`
		DashURL      string      `json:"dash_url"`
		HLSURL       string      `json:"hls_url"`
		Encoder      string      `json:"encoder,omitempty"`
		WorkerID     string      `json:"worker_id,omitempty"`
		Resolutions  []string    `json:"resolutions,omitempty"`
		Renditions   []Rendition `json:"renditions,omitempty"`
		DerivedBytes int64       `json:"derived_bytes"`
		EncodeSec    float64     `json:"encode_sec"`
	}
	readyStreams := map[string]playStreamResp{}
	readyFlags := map[string]bool{}
	for _, mName := range []string{"h264", "h265", "remux"} {
		if sst, ok := rec.Streams[mName]; ok && sst.Status == "ready" {
			sub := StreamSubPath(mName, sst.Rev)
			readyStreams[mName] = playStreamResp{
				Mode:         mName,
				Status:       "ready",
				Rev:          sst.Rev,
				DashURL:      fmt.Sprintf("%s/api/p/%s/%s/manifest.mpd", base, token, sub),
				HLSURL:       fmt.Sprintf("%s/api/p/%s/%s/master.m3u8", base, token, sub),
				Encoder:      sst.Encoder,
				WorkerID:     sst.WorkerID,
				Resolutions:  sst.Resolutions,
				Renditions:   sst.Renditions,
				DerivedBytes: sst.DerivedBytes,
				EncodeSec:    sst.EncodeSec,
			}
			readyFlags[mName] = true
		}
	}

	mode, activeCodec := decidePlayMode(rec, req.Codec, readyFlags)

	var dashURL, hlsURL string
	if activeCodec != "" {
		dashURL = readyStreams[activeCodec].DashURL
		hlsURL = readyStreams[activeCodec].HLSURL
	}

	type subResp struct {
		Index int    `json:"index"`
		Lang  string `json:"lang"`
		Title string `json:"title"`
		URL   string `json:"url"`
	}
	subs := make([]subResp, 0)
	hasCMAF := len(readyStreams) > 0
	if hasCMAF && len(rec.Subtitles) > 0 {
		for _, sub := range rec.Subtitles {
			subKey := fmt.Sprintf("%s/%s/subs/sub_%d.vtt", s.cfg.DerivedPrefix, rec.ETag, sub.Index)
			if s3c.Exists(r.Context(), bucket, subKey) {
				subs = append(subs, subResp{
					Index: sub.Index,
					Lang:  sub.Lang,
					Title: sub.Title,
					URL:   fmt.Sprintf("%s/api/p/%s/subs/sub_%d.vtt", base, token, sub.Index),
				})
			}
		}
	}

	prog, _ := s.db.GetProgress(rec.ID, req.ViewerID)

	writeJSON(w, http.StatusOK, map[string]any{
		"mode":           mode,
		"active_codec":   activeCodec,
		"direct_url":     directURL,
		"dash_url":       dashURL,
		"hls_url":        hlsURL,
		"streams":        readyStreams,
		"thumb_url":      thumbURL,
		"subtitles":      subs,
		"can_remux":      CanRemuxSource(rec),
		"expires_at":     expAt.Format(time.RFC3339),
		"derived_prefix": fmt.Sprintf("%s/%s/", s.cfg.DerivedPrefix, rec.ETag),
		"progress":       prog,
		"media":          rec,
	})
}

func decidePlayMode(rec *MediaRecord, reqCodec string, readyCodecs map[string]bool) (mode, activeCodec string) {
	want := ""
	if strings.TrimSpace(reqCodec) != "" {
		want = NormalizeMode(reqCodec)
	}

	if want != "" {
		if readyCodecs[want] {
			return "cmaf", want
		}
		if sst, ok := rec.Streams[want]; ok && (sst.Status == "queued" || sst.Status == "running") {
			return "transcoding", ""
		}
		return "needs_transcode", ""
	}

	for _, mName := range []string{"h264", "h265", "remux"} {
		if readyCodecs[mName] {
			return "cmaf", mName
		}
	}
	if rec.CanDirectPlay {
		return "direct", ""
	}
	if rec.CMAFStatus == "queued" || rec.CMAFStatus == "running" {
		return "transcoding", ""
	}
	return "needs_transcode", ""
}

func (s *Server) handleTranscode(w http.ResponseWriter, r *http.Request) {
	ak, sk, s3c, ok, st, msg := s.extractTenant(r)
	if !ok {
		writeErr(w, st, msg)
		return
	}

	var req struct {
		Bucket      string   `json:"bucket"`
		ObjectKey   string   `json:"object_key"`
		Mode        string   `json:"mode"`        // h264 | h265 | remux
		Resolutions []string `json:"resolutions"` // subset of ["original", "1080p", "720p", "360p"]
		Force       bool     `json:"force"`
	}
	if status, msg := decodeJSONBody(w, r, &req); status != 0 {
		writeErr(w, status, msg)
		return
	}
	bucket, key, err := s.validateObjectInput(req.Bucket, req.ObjectKey)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !IsValidMode(req.Mode) {
		writeErr(w, http.StatusBadRequest, "unsupported mode; allowed values: h264, h265, remux")
		return
	}

	rec, code, errMsg := s.ensureIndexed(r.Context(), s3c, bucket, key, ak, sk)
	if code != http.StatusOK {
		writeErr(w, code, errMsg)
		return
	}

	mode := NormalizeMode(req.Mode)
	renditions, resolvedLabels, err := BuildCustomLadder(rec, mode, req.Resolutions)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	if cur, exists := rec.Streams[mode]; exists && cur.Status == "ready" && !req.Force {
		// Reuse ready output only if resolutions match (or caller didn't specify custom resolutions)
		if len(req.Resolutions) == 0 || slices.Equal(cur.Resolutions, resolvedLabels) {
			writeJSON(w, http.StatusOK, map[string]any{
				"id":                   rec.ID,
				"bucket":               rec.Bucket,
				"object_key":           rec.ObjectKey,
				"etag":                 rec.ETag,
				"mode":                 mode,
				"status":               "ready",
				"progress":             100,
				"encoder":              cur.Encoder,
				"resolved_resolutions": cur.Resolutions,
				"renditions":           cur.Renditions,
				"derived_bytes":        cur.DerivedBytes,
				"encode_sec":           cur.EncodeSec,
				"message":              "already ready (pass force: true or choose different resolutions to re-encode)",
			})
			return
		}
	}

	// Per-tenant active job quota (prevents one tenant from monopolizing the worker pool)
	if s.cfg.TenantMaxActiveJobs > 0 {
		activeCnt, qerr := s.db.CountActiveJobsByBucket(r.Context(), bucket)
		if qerr != nil {
			writeErr(w, http.StatusInternalServerError, "failed to check tenant transcode quota")
			return
		}
		if activeCnt >= s.cfg.TenantMaxActiveJobs {
			writeErr(w, http.StatusTooManyRequests, fmt.Sprintf("tenant active transcode quota exceeded (%d/%d)", activeCnt, s.cfg.TenantMaxActiveJobs))
			return
		}
	}

	// Verify caller credentials have write permission on derived prefix BEFORE consuming worker CPU
	if werr := s3c.CheckWritePermission(r.Context(), bucket, s.cfg.DerivedPrefix); werr != nil {
		code, em := ClassifyS3Error(werr)
		writeErr(w, code, em)
		return
	}

	started, jobID, labels, rends, err := s.tc.Enqueue(r.Context(), rec, mode, req.Resolutions, ak, sk)
	if err != nil {
		if strings.Contains(err.Error(), "does not support") || strings.Contains(err.Error(), "only supports") || strings.Contains(err.Error(), "unsupported resolution") {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	_ = renditions

	writeJSON(w, http.StatusAccepted, map[string]any{
		"id":                   rec.ID,
		"job_id":               jobID,
		"bucket":               rec.Bucket,
		"object_key":           rec.ObjectKey,
		"etag":                 rec.ETag,
		"mode":                 mode,
		"status":               "queued",
		"started":              started,
		"progress":             0,
		"resolved_resolutions": labels,
		"renditions":           rends,
	})
}

func (s *Server) handleTranscodeStatus(w http.ResponseWriter, r *http.Request) {
	_, _, s3c, ok, st, msg := s.extractTenant(r)
	if !ok {
		writeErr(w, st, msg)
		return
	}

	var req struct {
		Bucket    string `json:"bucket"`
		ObjectKey string `json:"object_key"`
		Mode      string `json:"mode"` // optional: filter top-level fields to h264 | h265 | remux
	}
	if status, msg := decodeJSONBody(w, r, &req); status != 0 {
		writeErr(w, status, msg)
		return
	}
	bucket, key, err := s.validateObjectInput(req.Bucket, req.ObjectKey)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !IsValidMode(req.Mode) {
		writeErr(w, http.StatusBadRequest, "unsupported mode; allowed values: h264, h265, remux")
		return
	}

	if _, err := s3c.HeadObject(r.Context(), bucket, key); err != nil {
		code, em := ClassifyS3Error(err)
		writeErr(w, code, em)
		return
	}

	rec, err := s.db.Get(bucket, key)
	if errors.Is(err, sql.ErrNoRows) {
		writeJSON(w, http.StatusOK, map[string]any{
			"id":         MakeMediaID(bucket, key),
			"bucket":     bucket,
			"object_key": key,
			"status":     "none",
			"progress":   0,
			"streams":    map[string]StreamState{},
		})
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "db lookup failed")
		return
	}

	resp := map[string]any{
		"id":            rec.ID,
		"bucket":        rec.Bucket,
		"object_key":    rec.ObjectKey,
		"etag":          rec.ETag,
		"status":        rec.CMAFStatus,
		"mode":          rec.CMAFMode,
		"progress":      rec.CMAFProgress,
		"derived_bytes": rec.DerivedBytes,
		"encode_sec":    rec.EncodeSec,
		"error":         rec.CMAFError,
		"streams":       rec.Streams,
	}

	if strings.TrimSpace(req.Mode) != "" {
		want := NormalizeMode(req.Mode)
		if sst, exists := rec.Streams[want]; exists {
			resp["status"] = sst.Status
			resp["mode"] = sst.Mode
			resp["progress"] = sst.Progress
			resp["encoder"] = sst.Encoder
			resp["worker_id"] = sst.WorkerID
			resp["resolutions"] = sst.Resolutions
			resp["renditions"] = sst.Renditions
			resp["derived_bytes"] = sst.DerivedBytes
			resp["encode_sec"] = sst.EncodeSec
			resp["error"] = sst.Error
		} else {
			resp["status"] = "none"
			resp["mode"] = want
			resp["progress"] = 0
			resp["derived_bytes"] = 0
			resp["encode_sec"] = 0
			resp["error"] = ""
		}
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteDerived(w http.ResponseWriter, r *http.Request) {
	_, _, s3c, ok, st, msg := s.extractTenant(r)
	if !ok {
		writeErr(w, st, msg)
		return
	}

	var req struct {
		Bucket    string `json:"bucket"`
		ObjectKey string `json:"object_key"`
		ETag      string `json:"etag"`
		Mode      string `json:"mode"` // optional: "" or "all" deletes everything; "h264"|"h265"|"remux" deletes only that codec dir
	}
	if status, msg := decodeJSONBody(w, r, &req); status != 0 {
		writeErr(w, status, msg)
		return
	}
	bucket := strings.TrimSpace(req.Bucket)
	key := strings.TrimPrefix(strings.TrimSpace(req.ObjectKey), "/")
	if bucket == "" || (key == "" && strings.TrimSpace(req.ETag) == "") {
		writeErr(w, http.StatusBadRequest, "bucket and (object_key or etag) are required")
		return
	}
	if strings.Contains(bucket, "/") || strings.Contains(bucket, "..") || strings.Contains(key, "..") {
		writeErr(w, http.StatusBadRequest, "invalid bucket or object_key")
		return
	}

	modeFilter := strings.ToLower(strings.TrimSpace(req.Mode))
	if modeFilter != "" && modeFilter != "all" && !IsValidMode(modeFilter) {
		writeErr(w, http.StatusBadRequest, "unsupported mode; allowed values: all, h264, h265, remux")
		return
	}

	if err := s3c.HeadBucket(r.Context(), bucket); err != nil {
		code, em := ClassifyS3Error(err)
		writeErr(w, code, em)
		return
	}

	etag := CleanETag(req.ETag)
	var existing *MediaRecord
	headMatched := false
	if key != "" {
		if rec, err := s.db.Get(bucket, key); err == nil {
			existing = rec
			if etag == "" {
				etag = rec.ETag
			}
		} else if etag == "" {
			if info, herr := s3c.HeadObject(r.Context(), bucket, key); herr == nil {
				etag = info.ETag
				headMatched = true
			}
		}
	}

	if etag == "" || strings.Contains(etag, "/") || strings.Contains(etag, "..") {
		writeJSON(w, http.StatusOK, map[string]any{
			"deleted_index": false,
			"gc_objects":    0,
			"message":       "no matching derived etag found",
		})
		return
	}

	// Verify caller-supplied raw etag corresponds to an indexed record in this bucket (or live HeadObject match)
	if existing == nil && !headMatched {
		cnt, cerr := s.db.CountByETag(bucket, etag)
		if cerr != nil {
			writeErr(w, http.StatusInternalServerError, "failed to verify derived etag ownership")
			return
		}
		if cnt == 0 {
			writeJSON(w, http.StatusOK, map[string]any{
				"deleted_index": false,
				"gc_objects":    0,
				"message":       "no indexed derived media matches bucket and etag",
			})
			return
		}
	}

	// Selective per-codec cleanup: prove S3 delete/write permission FIRST before cancelling jobs or mutating DB
	if modeFilter != "" && modeFilter != "all" {
		normMode := NormalizeMode(modeFilter)
		prefix := fmt.Sprintf("%s/%s/%s/", s.cfg.DerivedPrefix, etag, ModeSubDir(normMode))
		del, derr := s3c.DeletePrefix(r.Context(), bucket, prefix)
		if derr != nil {
			code, em := ClassifyS3Error(derr)
			writeErr(w, code, em)
			return
		}
		if del == 0 {
			if werr := s3c.CheckWritePermission(r.Context(), bucket, s.cfg.DerivedPrefix); werr != nil {
				code, em := ClassifyS3Error(werr)
				writeErr(w, code, em)
				return
			}
		}
		if err := s.db.CancelActiveJobs(r.Context(), bucket, etag, normMode); err != nil {
			log.Printf("[gateway/delete] cancel active jobs warning bucket=%s etag=%s: %v", sanitizeLogValue(bucket), sanitizeLogValue(etag), err)
		}
		if _, err := s.db.RemoveStreamState(bucket, etag, normMode); err != nil {
			log.Printf("[gateway/delete] remove stream state warning bucket=%s etag=%s: %v", sanitizeLogValue(bucket), sanitizeLogValue(etag), err)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"bucket":        bucket,
			"etag":          etag,
			"mode":          normMode,
			"deleted_index": false,
			"gc_objects":    del,
		})
		return
	}

	// Full cleanup: verify S3 delete/write permission FIRST before cancelling active jobs or deleting media_items / watch_progress
	curRefs, cerr := s.db.CountByETag(bucket, etag)
	if cerr != nil {
		writeErr(w, http.StatusInternalServerError, "failed to verify etag references")
		return
	}
	willDeletePrefix := (existing == nil && curRefs == 0) || (existing != nil && curRefs <= 1)

	gcCount := 0
	if willDeletePrefix {
		prefix := fmt.Sprintf("%s/%s/", s.cfg.DerivedPrefix, etag)
		del, derr := s3c.DeletePrefix(r.Context(), bucket, prefix)
		if derr != nil {
			code, em := ClassifyS3Error(derr)
			writeErr(w, code, em)
			return
		}
		if del == 0 {
			if werr := s3c.CheckWritePermission(r.Context(), bucket, s.cfg.DerivedPrefix); werr != nil {
				code, em := ClassifyS3Error(werr)
				writeErr(w, code, em)
				return
			}
		}
		gcCount = del
	} else {
		if werr := s3c.CheckWritePermission(r.Context(), bucket, s.cfg.DerivedPrefix); werr != nil {
			code, em := ClassifyS3Error(werr)
			writeErr(w, code, em)
			return
		}
	}

	if err := s.db.CancelActiveJobs(r.Context(), bucket, etag, "all"); err != nil {
		log.Printf("[gateway/delete] cancel all active jobs warning bucket=%s etag=%s: %v", sanitizeLogValue(bucket), sanitizeLogValue(etag), err)
	}
	deletedIndex := false
	if existing != nil {
		if err := s.db.Delete(existing.ID); err == nil {
			deletedIndex = true
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"bucket":        bucket,
		"etag":          etag,
		"mode":          "all",
		"deleted_index": deletedIndex,
		"gc_objects":    gcCount,
	})
}

func (s *Server) handleSaveProgress(w http.ResponseWriter, r *http.Request) {
	_, _, s3c, ok, st, msg := s.extractTenant(r)
	if !ok {
		writeErr(w, st, msg)
		return
	}

	var req struct {
		Bucket    string  `json:"bucket"`
		ObjectKey string  `json:"object_key"`
		ViewerID  string  `json:"viewer_id"`
		Position  float64 `json:"position"`
		Duration  float64 `json:"duration"`
	}
	if status, msg := decodeJSONBody(w, r, &req); status != 0 {
		writeErr(w, status, msg)
		return
	}
	bucket, key, err := s.validateObjectInput(req.Bucket, req.ObjectKey)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s3c.HeadBucket(r.Context(), bucket); err != nil {
		code, em := ClassifyS3Error(err)
		writeErr(w, code, em)
		return
	}
	if req.Position < 0 {
		req.Position = 0
	}
	id := MakeMediaID(bucket, key)
	if _, err := s.db.GetByID(id); errors.Is(err, sql.ErrNoRows) {
		writeErr(w, http.StatusNotFound, "media not indexed yet; call POST /api/play first")
		return
	}
	if err := s.db.SaveProgress(id, req.ViewerID, req.Position, req.Duration); err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to save progress")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":        true,
		"media_id":  id,
		"viewer_id": defaultStr(req.ViewerID, "default"),
		"position":  req.Position,
	})
}

func isAllowedDerivedPath(subPath string) bool {
	switch strings.ToLower(filepath.Ext(subPath)) {
	case ".mpd", ".m3u8", ".m4s", ".mp4", ".vtt", ".jpg", ".jpeg":
		return true
	default:
		return false
	}
}

const derivedMediaCSP = "default-src 'none'; media-src 'self'; img-src 'self'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'"

func (s *Server) handlePlayProxy(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimSpace(r.PathValue("token"))
	subPath := strings.TrimPrefix(path.Clean("/"+r.PathValue("path")), "/")
	if token == "" || subPath == "" || strings.Contains(subPath, "..") {
		writeErr(w, http.StatusBadRequest, "invalid play path")
		return
	}
	// Strict allowlist prevents same-origin stored XSS via tenant-uploaded HTML/SVG/JS files under .stream-media/
	if !isAllowedDerivedPath(subPath) {
		writeErr(w, http.StatusNotFound, "derived media asset not found")
		return
	}

	payload, err := s.tokens.Open(token)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, err.Error())
		return
	}

	s3c, err := s.s3f.ForCreds(r.Context(), payload.AK, payload.SK)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "S3 client init failed")
		return
	}

	key := fmt.Sprintf("%s/%s/%s", s.cfg.DerivedPrefix, payload.ETag, subPath)
	ext := strings.ToLower(filepath.Ext(subPath))

	setDerivedHeaders := func(etag string, contentLen int64, hasLen bool, lastMod time.Time) {
		// Always enforce gateway MIME type (never trust S3 object Content-Type metadata)
		w.Header().Set("Content-Type", mimeForDerived(subPath))
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// Block all script execution without using "sandbox" (which turns direct MediaDocument navigation
		// of video/mp4 or master.m3u8 into an opaque null origin and triggers sandboxed frame errors).
		w.Header().Set("Content-Security-Policy", derivedMediaCSP)
		w.Header().Set("Accept-Ranges", "bytes")
		if ext == ".m4s" || ext == ".jpg" || ext == ".jpeg" || ext == ".vtt" {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "public, max-age=300")
		}
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		if hasLen {
			w.Header().Set("Content-Length", strconv.FormatInt(contentLen, 10))
		}
		if !lastMod.IsZero() {
			w.Header().Set("Last-Modified", lastMod.UTC().Format(http.TimeFormat))
		}
	}

	if r.Method == http.MethodHead {
		info, err := s3c.HeadObject(r.Context(), payload.Bucket, key)
		if err != nil {
			code, em := ClassifyS3Error(err)
			writeErr(w, code, em)
			return
		}
		setDerivedHeaders(info.ETag, info.Size, true, info.LastModified)
		w.WriteHeader(http.StatusOK)
		return
	}

	rangeHdr := r.Header.Get("Range")
	out, err := s3c.GetObject(r.Context(), payload.Bucket, key, rangeHdr)
	if err != nil {
		code, em := ClassifyS3Error(err)
		writeErr(w, code, em)
		return
	}
	defer out.Body.Close()

	var cl int64
	hasLen := out.ContentLength != nil
	if hasLen {
		cl = aws.ToInt64(out.ContentLength)
	}
	var lastMod time.Time
	if out.LastModified != nil {
		lastMod = *out.LastModified
	}
	setDerivedHeaders(aws.ToString(out.ETag), cl, hasLen, lastMod)
	if rangeHdr != "" && out.ContentRange != nil {
		w.Header().Set("Content-Range", aws.ToString(out.ContentRange))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_, _ = io.Copy(w, out.Body)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) (int, string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return http.StatusRequestEntityTooLarge, "request body too large (max 64KB)"
		}
		return http.StatusBadRequest, "invalid json body"
	}
	return 0, ""
}

func (s *Server) baseURL(r *http.Request) string {
	if s.cfg.PublicBaseURL != "" {
		return s.cfg.PublicBaseURL
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = "127.0.0.1" + s.cfg.ListenAddr
	}
	return scheme + "://" + host
}

func withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[gateway/panic] %s %s panic=%v\n%s", r.Method, sanitizeLogValue(r.URL.Path), rec, debug.Stack())
				writeErr(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func withCORS(allowedOrigins []string, next http.Handler) http.Handler {
	allowAll := len(allowedOrigins) == 0
	allowedMap := make(map[string]bool, len(allowedOrigins))
	for _, o := range allowedOrigins {
		if o == "*" {
			allowAll = true
		} else {
			allowedMap[o] = true
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if allowAll {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else if origin := r.Header.Get("Origin"); origin != "" && allowedMap[origin] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Range, X-S3-Access-Key, X-S3-Secret-Key")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Accept-Ranges, Content-Length, ETag")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func defaultStr(v, fb string) string {
	if strings.TrimSpace(v) == "" {
		return fb
	}
	return v
}
