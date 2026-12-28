package gateway

import (
	"bufio"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const minExplicitSecretLen = 32

type Config struct {
	Role                 string // all | api | worker
	NodeID               string
	ListenAddr           string
	WorkerHealthAddr     string
	DataDir              string
	DatabaseURL          string // empty -> SQLite (single-node); postgres://... -> PostgreSQL HA
	PublicBaseURL        string
	S3Endpoints          []string
	S3PublicEndpoint     string
	S3Region             string
	S3UsePathStyle       bool
	S3PresignTTL         time.Duration
	DerivedPrefix        string
	TranscodeConcurrency int
	ThumbConcurrency     int
	FFmpegThreads        int
	TranscodeTmpDir      string
	JobLeaseDuration     time.Duration
	JobHeartbeatInterval time.Duration
	JobPollInterval      time.Duration
	JobMaxAttempts       int
	JobCredTTL           time.Duration
	JobExecTimeout       time.Duration
	DrainTimeout         time.Duration
	DocsDisabled         bool
	HealthExposeDetails  bool
	CORSAllowedOrigins   []string
	PlayTokenKey         [32]byte
	LegacyTokenKey       [32]byte
	TokenSignVersion     string // "v2" (default, HKDF) or "v1" (rolling-upgrade Phase 1 compat with v3.0 peers)
	HasExplicitTokenKey  bool
}

func LoadConfig(roleOverride string) (*Config, error) {
	loadDotEnv(".env")
	loadDotEnv("../.env")

	role := strings.ToLower(strings.TrimSpace(roleOverride))
	if role == "" {
		role = strings.ToLower(strings.TrimSpace(getEnv("GATEWAY_ROLE", "all")))
	}
	switch role {
	case "all", "api", "worker":
	default:
		return nil, fmt.Errorf("invalid GATEWAY_ROLE %q: must be one of all, api, worker", role)
	}

	endpointsRaw := getEnv("S3_ENDPOINTS", getEnv("S3_ENDPOINT", "http://10.19.1.93:8333,http://10.19.1.91:8333,http://10.19.1.92:8333"))
	var endpoints []string
	for _, ep := range strings.Split(endpointsRaw, ",") {
		ep = strings.TrimSpace(ep)
		if ep != "" {
			endpoints = append(endpoints, strings.TrimRight(ep, "/"))
		}
	}
	if len(endpoints) == 0 {
		endpoints = []string{"http://10.19.1.93:8333"}
	}

	publicEP := strings.TrimRight(strings.TrimSpace(getEnv("S3_PUBLIC_ENDPOINT", "")), "/")
	if publicEP == "" {
		publicEP = endpoints[0]
	}

	ttl := getEnvDuration("S3_PRESIGN_TTL", 2*time.Hour)
	leaseDur := getEnvDuration("JOB_LEASE_DURATION", 45*time.Second)
	if leaseDur < 15*time.Second {
		leaseDur = 15 * time.Second
	}
	hbInterval := getEnvDuration("JOB_HEARTBEAT_INTERVAL", 10*time.Second)
	if hbInterval < 2*time.Second {
		hbInterval = 2 * time.Second
	}
	if hbInterval >= leaseDur/2 {
		hbInterval = leaseDur / 3
	}
	pollInterval := getEnvDuration("JOB_POLL_INTERVAL", 1500*time.Millisecond)
	if pollInterval < 200*time.Millisecond {
		pollInterval = 200 * time.Millisecond
	}
	jobCredTTL := getEnvDuration("JOB_CRED_TTL", 6*time.Hour)
	if jobCredTTL < 10*time.Minute {
		jobCredTTL = 10 * time.Minute
	}
	jobExecTimeout := getEnvDuration("JOB_EXEC_TIMEOUT", 4*time.Hour)
	if jobExecTimeout < 5*time.Minute {
		jobExecTimeout = 5 * time.Minute
	}
	drainTimeout := getEnvDuration("DRAIN_TIMEOUT", 30*time.Minute)

	concurrency := getEnvInt("TRANSCODE_CONCURRENCY", 2, 1)
	thumbConc := getEnvInt("THUMB_CONCURRENCY", 2, 1)
	threads := getEnvInt("FFMPEG_THREADS", 6, 1)
	maxAttempts := getEnvInt("JOB_MAX_ATTEMPTS", 3, 1)

	dataDir := getEnv("DATA_DIR", "./data")
	dbURL := strings.TrimSpace(getEnv("DATABASE_URL", getEnv("PG_DSN", "")))
	if dbURL == "" {
		if role == "api" || role == "worker" {
			return nil, fmt.Errorf("DATABASE_URL (PostgreSQL DSN) is required when GATEWAY_ROLE=%s", role)
		}
		_ = os.MkdirAll(dataDir, 0o755)
	}

	derivedPrefix := strings.Trim(strings.TrimSpace(getEnv("DERIVED_PREFIX", ".stream-media")), "/")
	if derivedPrefix == "" {
		derivedPrefix = ".stream-media"
	}

	tmpDir := strings.TrimSpace(getEnv("TRANSCODE_TMP_DIR", ""))
	if tmpDir != "" {
		_ = os.MkdirAll(tmpDir, 0o755)
	}

	envSecret := getEnv("PLAY_TOKEN_SECRET", "")
	if envSecret == "" && (role == "api" || role == "worker") {
		return nil, fmt.Errorf("PLAY_TOKEN_SECRET must be explicitly configured and identical across all nodes when GATEWAY_ROLE=%s", role)
	}
	if envSecret != "" && len(envSecret) < minExplicitSecretLen {
		return nil, fmt.Errorf("PLAY_TOKEN_SECRET is too short (%d chars); must be at least %d random characters (e.g. openssl rand -hex 32)", len(envSecret), minExplicitSecretLen)
	}
	key, legacyKey, err := loadOrGenerateTokenKey(dataDir, envSecret)
	if err != nil {
		return nil, err
	}
	signVer := strings.ToLower(strings.TrimSpace(getEnv("TOKEN_SIGN_VERSION", "v2")))
	if signVer != "v1" && signVer != "v2" {
		return nil, fmt.Errorf("invalid TOKEN_SIGN_VERSION %q: must be v1 or v2", signVer)
	}

	corsRaw := getEnv("CORS_ALLOWED_ORIGINS", "*")
	var corsOrigins []string
	for _, o := range strings.Split(corsRaw, ",") {
		o = strings.TrimSpace(o)
		if o != "" {
			corsOrigins = append(corsOrigins, o)
		}
	}
	if len(corsOrigins) == 0 {
		corsOrigins = []string{"*"}
	}

	nodeID := strings.TrimSpace(getEnv("NODE_ID", getEnv("WORKER_ID", "")))
	if nodeID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "node"
		}
		nodeID = fmt.Sprintf("%s-%s-%d", role, host, os.Getpid())
	}

	return &Config{
		Role:                 role,
		NodeID:               nodeID,
		ListenAddr:           getEnv("LISTEN_ADDR", ":8090"),
		WorkerHealthAddr:     strings.TrimSpace(getEnv("WORKER_HEALTH_ADDR", "")),
		DataDir:              dataDir,
		DatabaseURL:          dbURL,
		PublicBaseURL:        strings.TrimRight(strings.TrimSpace(getEnv("PUBLIC_BASE_URL", "")), "/"),
		S3Endpoints:          endpoints,
		S3PublicEndpoint:     publicEP,
		S3Region:             getEnv("S3_REGION", "us-east-1"),
		S3UsePathStyle:       getEnvBool("S3_USE_PATH_STYLE", true),
		S3PresignTTL:         ttl,
		DerivedPrefix:        derivedPrefix,
		TranscodeConcurrency: concurrency,
		ThumbConcurrency:     thumbConc,
		FFmpegThreads:        threads,
		TranscodeTmpDir:      tmpDir,
		JobLeaseDuration:     leaseDur,
		JobHeartbeatInterval: hbInterval,
		JobPollInterval:      pollInterval,
		JobMaxAttempts:       maxAttempts,
		JobCredTTL:           jobCredTTL,
		JobExecTimeout:       jobExecTimeout,
		DrainTimeout:         drainTimeout,
		DocsDisabled:         !getEnvBool("DOCS_ENABLED", true),
		HealthExposeDetails:  getEnvBool("HEALTH_EXPOSE_DETAILS", false),
		CORSAllowedOrigins:   corsOrigins,
		PlayTokenKey:         key,
		LegacyTokenKey:       legacyKey,
		TokenSignVersion:     signVer,
		HasExplicitTokenKey:  envSecret != "",
	}, nil
}

func (c *Config) DBPath() string {
	return filepath.Join(c.DataDir, "stream_gateway.db")
}

// RedactedDatabaseURL strips credentials so DSN passwords never appear in logs or health endpoints.
func (c *Config) RedactedDatabaseURL() string {
	if c.DatabaseURL == "" {
		return "sqlite://" + c.DBPath()
	}
	u, err := url.Parse(c.DatabaseURL)
	if err != nil {
		return "postgres://<redacted>"
	}
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	return u.String()
}

// hkdfSHA25632 implements RFC 5869 HKDF-SHA256 for a single 32-byte output key block using only stdlib crypto.
func hkdfSHA25632(ikm, salt, info []byte) [32]byte {
	if len(salt) == 0 {
		salt = make([]byte, sha256.Size)
	}
	// Extract: PRK = HMAC-Hash(salt, IKM)
	extract := hmac.New(sha256.New, salt)
	extract.Write(ikm)
	prk := extract.Sum(nil)

	// Expand (L = 32 = HashLen, N = 1): T(1) = HMAC-Hash(PRK, info || 0x01)
	expand := hmac.New(sha256.New, prk)
	expand.Write(info)
	expand.Write([]byte{0x01})
	var out [32]byte
	copy(out[:], expand.Sum(nil))
	return out
}

func deriveMasterKey(secret string) [32]byte {
	return hkdfSHA25632([]byte(secret), []byte("s3-stream-gateway-salt-v2"), []byte("s3gw-master-key-v2"))
}

func loadOrGenerateTokenKey(dataDir, envSecret string) ([32]byte, [32]byte, error) {
	if envSecret != "" {
		return deriveMasterKey(envSecret), sha256.Sum256([]byte(envSecret)), nil
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return [32]byte{}, [32]byte{}, fmt.Errorf("create data dir: %w", err)
	}
	secretFile := filepath.Join(dataDir, ".play_token_secret")
	if raw, err := os.ReadFile(secretFile); err == nil {
		s := strings.TrimSpace(string(raw))
		if len(s) >= minExplicitSecretLen {
			return deriveMasterKey(s), sha256.Sum256([]byte(s)), nil
		}
		return [32]byte{}, [32]byte{}, fmt.Errorf("existing %s is corrupt or shorter than %d chars; remove it or set PLAY_TOKEN_SECRET", secretFile, minExplicitSecretLen)
	}

	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return [32]byte{}, [32]byte{}, fmt.Errorf("generate play token secret: %w", err)
	}
	hexKey := hex.EncodeToString(buf)

	// Atomic create with O_CREATE|O_EXCL so concurrent single-node startups never race or overwrite
	f, err := os.OpenFile(secretFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		_, werr := f.WriteString(hexKey + "\n")
		cerr := f.Close()
		if werr != nil || cerr != nil {
			_ = os.Remove(secretFile)
			return [32]byte{}, [32]byte{}, fmt.Errorf("write %s: %v", secretFile, werr)
		}
		return deriveMasterKey(hexKey), sha256.Sum256([]byte(hexKey)), nil
	}
	if os.IsExist(err) {
		if raw, rerr := os.ReadFile(secretFile); rerr == nil {
			s := strings.TrimSpace(string(raw))
			if len(s) >= minExplicitSecretLen {
				return deriveMasterKey(s), sha256.Sum256([]byte(s)), nil
			}
		}
	}
	return deriveMasterKey(hexKey), sha256.Sum256([]byte(hexKey)), nil
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if idx := strings.Index(v, " #"); idx >= 0 {
			v = strings.TrimSpace(v[:idx])
		}
		v = strings.Trim(v, `"'`)
		if k != "" && os.Getenv(k) == "" {
			_ = os.Setenv(k, v)
		}
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return b
}

func getEnvInt(key string, fallback, minVal int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || n < minVal {
		return fallback
	}
	return n
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
