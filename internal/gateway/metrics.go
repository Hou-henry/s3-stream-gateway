package gateway

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics provides zero-dependency Prometheus / OpenMetrics exposition for API & Worker nodes.
type Metrics struct {
	mu              sync.Mutex
	httpRequests    map[string]uint64
	httpLatBuckets  map[string][]uint64
	httpLatSum      map[string]float64
	httpLatCount    map[string]uint64
	probeTotal      map[string]uint64
	transcodeTotal  map[string]uint64
	s3Errors        map[string]uint64
	probeInFlight   atomic.Int64
	s3Failovers     atomic.Uint64
	rateLimitReject atomic.Uint64
}

var defaultMetrics = newMetrics()

var latencyBounds = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0}

func newMetrics() *Metrics {
	return &Metrics{
		httpRequests:   make(map[string]uint64),
		httpLatBuckets: make(map[string][]uint64),
		httpLatSum:     make(map[string]float64),
		httpLatCount:   make(map[string]uint64),
		probeTotal:     make(map[string]uint64),
		transcodeTotal: make(map[string]uint64),
		s3Errors:       make(map[string]uint64),
	}
}

func (m *Metrics) ObserveHTTP(method, route string, status int, dur time.Duration) {
	statusClass := fmt.Sprintf("%dxx", status/100)
	reqKey := fmt.Sprintf(`method=%q,route=%q,status=%q`, method, route, statusClass)
	sec := dur.Seconds()

	m.mu.Lock()
	m.httpRequests[reqKey]++
	b, ok := m.httpLatBuckets[route]
	if !ok {
		b = make([]uint64, len(latencyBounds)+1)
		m.httpLatBuckets[route] = b
	}
	placed := false
	for i, ub := range latencyBounds {
		if sec <= ub {
			b[i]++
			placed = true
			break
		}
	}
	if !placed {
		b[len(latencyBounds)]++
	}
	m.httpLatSum[route] += sec
	m.httpLatCount[route]++
	m.mu.Unlock()
}

func (m *Metrics) IncProbe(result string) {
	m.mu.Lock()
	m.probeTotal[result]++
	m.mu.Unlock()
}

func (m *Metrics) IncTranscode(mode, result string) {
	key := fmt.Sprintf(`mode=%q,result=%q`, mode, result)
	m.mu.Lock()
	m.transcodeTotal[key]++
	m.mu.Unlock()
}

func (m *Metrics) IncS3Error(op string, code int) {
	key := fmt.Sprintf(`op=%q,code="%d"`, op, code)
	m.mu.Lock()
	m.s3Errors[key]++
	m.mu.Unlock()
}

func (m *Metrics) Handler(db Store, tc *Transcoder) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var sb strings.Builder
		sb.WriteString("# HELP s3gw_http_requests_total Total HTTP requests by method, route, and status class.\n")
		sb.WriteString("# TYPE s3gw_http_requests_total counter\n")

		m.mu.Lock()
		reqKeys := sortedKeys(m.httpRequests)
		for _, k := range reqKeys {
			fmt.Fprintf(&sb, "s3gw_http_requests_total{%s} %d\n", k, m.httpRequests[k])
		}

		sb.WriteString("# HELP s3gw_http_request_duration_seconds HTTP request duration histogram.\n")
		sb.WriteString("# TYPE s3gw_http_request_duration_seconds histogram\n")
		routes := sortedKeysSlice(m.httpLatBuckets)
		for _, route := range routes {
			buckets := m.httpLatBuckets[route]
			var cum uint64
			for i, ub := range latencyBounds {
				cum += buckets[i]
				fmt.Fprintf(&sb, "s3gw_http_request_duration_seconds_bucket{route=%q,le=\"%g\"} %d\n", route, ub, cum)
			}
			cum += buckets[len(latencyBounds)]
			fmt.Fprintf(&sb, "s3gw_http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", route, cum)
			fmt.Fprintf(&sb, "s3gw_http_request_duration_seconds_sum{route=%q} %.6f\n", route, m.httpLatSum[route])
			fmt.Fprintf(&sb, "s3gw_http_request_duration_seconds_count{route=%q} %d\n", route, m.httpLatCount[route])
		}

		sb.WriteString("# HELP s3gw_probe_total Total ffprobe executions by outcome.\n")
		sb.WriteString("# TYPE s3gw_probe_total counter\n")
		for _, k := range sortedKeys(m.probeTotal) {
			fmt.Fprintf(&sb, "s3gw_probe_total{result=%q} %d\n", k, m.probeTotal[k])
		}

		sb.WriteString("# HELP s3gw_transcode_jobs_total Total transcode job transitions.\n")
		sb.WriteString("# TYPE s3gw_transcode_jobs_total counter\n")
		for _, k := range sortedKeys(m.transcodeTotal) {
			fmt.Fprintf(&sb, "s3gw_transcode_jobs_total{%s} %d\n", k, m.transcodeTotal[k])
		}

		sb.WriteString("# HELP s3gw_s3_errors_total Total S3 errors by operation and HTTP code.\n")
		sb.WriteString("# TYPE s3gw_s3_errors_total counter\n")
		for _, k := range sortedKeys(m.s3Errors) {
			fmt.Fprintf(&sb, "s3gw_s3_errors_total{%s} %d\n", k, m.s3Errors[k])
		}
		m.mu.Unlock()

		fmt.Fprintf(&sb, "# TYPE s3gw_probe_inflight gauge\ns3gw_probe_inflight %d\n", m.probeInFlight.Load())
		fmt.Fprintf(&sb, "# TYPE s3gw_s3_failovers_total counter\ns3gw_s3_failovers_total %d\n", m.s3Failovers.Load())
		fmt.Fprintf(&sb, "# TYPE s3gw_rate_limit_rejected_total counter\ns3gw_rate_limit_rejected_total %d\n", m.rateLimitReject.Load())

		if tc != nil {
			fmt.Fprintf(&sb, "# TYPE s3gw_worker_active_jobs gauge\ns3gw_worker_active_jobs %d\n", tc.ActiveJobs())
		}
		if db != nil {
			if q, err := db.QueueStats(r.Context()); err == nil {
				fmt.Fprintf(&sb, "# TYPE s3gw_queue_queued gauge\ns3gw_queue_queued %d\n", q.Queued)
				fmt.Fprintf(&sb, "# TYPE s3gw_queue_running gauge\ns3gw_queue_running %d\n", q.Running)
				fmt.Fprintf(&sb, "# TYPE s3gw_queue_active_workers gauge\ns3gw_queue_active_workers %d\n", q.ActiveWorkers)
			}
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(sb.String()))
	}
}

func sortedKeys(m map[string]uint64) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func sortedKeysSlice(m map[string][]uint64) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func classifyRoute(path string) string {
	switch {
	case strings.HasPrefix(path, "/api/p/"):
		return "/api/p/:token/*"
	case path == "/api/play", path == "/api/transcode", path == "/api/transcode/status",
		path == "/api/derived", path == "/api/progress", path == "/api/health",
		path == "/metrics", path == "/docs", path == "/openapi.json":
		return path
	default:
		return "other"
	}
}

// redactAccessPath strips AES-GCM play tokens from /api/p/{token}/... before writing logs.
func redactAccessPath(p string) string {
	if !strings.HasPrefix(p, "/api/p/") {
		return sanitizeLogValue(p)
	}
	rest := strings.TrimPrefix(p, "/api/p/")
	if _, sub, ok := strings.Cut(rest, "/"); ok {
		return "/api/p/[redacted]/" + sanitizeLogValue(sub)
	}
	return "/api/p/[redacted]"
}

func newRequestID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func akFingerprint(ak string) string {
	ak = strings.TrimSpace(ak)
	if ak == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(ak))
	return hex.EncodeToString(sum[:4])
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		if first, _, ok := strings.Cut(xff, ","); ok {
			return strings.TrimSpace(first)
		}
		return xff
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		return xri
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

// withObservability records Prometheus metrics, attaches X-Request-ID, and writes token-redacted JSON access logs.
func withObservability(metrics *Metrics, logEnabled bool, logSink func(line string), next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if reqID == "" || len(reqID) > 64 {
			reqID = newRequestID()
		}
		reqID = sanitizeLogValue(reqID)
		w.Header().Set("X-Request-ID", reqID)

		cw := &statusCaptureWriter{ResponseWriter: w}
		next.ServeHTTP(cw, r)
		if cw.status == 0 {
			cw.status = http.StatusOK
		}
		dur := time.Since(start)
		route := classifyRoute(r.URL.Path)

		if metrics != nil {
			metrics.ObserveHTTP(r.Method, route, cw.status, dur)
		}
		if logEnabled && route != "/metrics" {
			entry := map[string]any{
				"ts":          start.UTC().Format(time.RFC3339Nano),
				"event":       "http_access",
				"req_id":      reqID,
				"method":      r.Method,
				"route":       route,
				"path":        redactAccessPath(r.URL.Path),
				"status":      cw.status,
				"bytes":       cw.bytes,
				"duration_ms": float64(dur.Microseconds()) / 1000.0,
				"remote_ip":   sanitizeLogValue(clientIP(r)),
			}
			if fp := akFingerprint(r.Header.Get("X-S3-Access-Key")); fp != "" {
				entry["ak_fp"] = fp
			}
			if b, err := json.Marshal(entry); err == nil {
				if logSink != nil {
					logSink(string(b))
				} else {
					log.Print(string(b))
				}
			}
		}
	})
}

// akRateLimiter implements a lightweight per-tenant-AK token bucket rate limiter with bounded memory.
type akRateLimiter struct {
	rps   float64
	burst float64

	mu      sync.Mutex
	buckets map[string]*tokenBucket
}

type tokenBucket struct {
	tokens   float64
	lastRef  time.Time
	lastSeen time.Time
}

func newAKRateLimiter(rps float64, burst int) *akRateLimiter {
	if rps <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return &akRateLimiter{
		rps:     rps,
		burst:   float64(burst),
		buckets: make(map[string]*tokenBucket, 64),
	}
}

func (rl *akRateLimiter) Allow(ak string) bool {
	if rl == nil {
		return true
	}
	key := akFingerprint(ak)
	if key == "" {
		return true
	}
	now := time.Now()
	rl.mu.Lock()
	defer rl.mu.Unlock()

	if len(rl.buckets) > 4096 {
		for k, b := range rl.buckets {
			if now.Sub(b.lastSeen) > 5*time.Minute {
				delete(rl.buckets, k)
			}
		}
	}
	b, ok := rl.buckets[key]
	if !ok {
		rl.buckets[key] = &tokenBucket{
			tokens:   rl.burst - 1,
			lastRef:  now,
			lastSeen: now,
		}
		return true
	}
	elapsed := now.Sub(b.lastRef).Seconds()
	b.tokens += elapsed * rl.rps
	if b.tokens > rl.burst {
		b.tokens = rl.burst
	}
	b.lastRef = now
	b.lastSeen = now
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}
