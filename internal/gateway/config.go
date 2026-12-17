package gateway

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr           string
	DataDir              string
	PublicBaseURL        string
	S3Endpoints          []string
	S3PublicEndpoint     string
	S3Region             string
	S3UsePathStyle       bool
	S3PresignTTL         time.Duration
	DerivedPrefix        string
	TranscodeConcurrency int
	FFmpegThreads        int
	TranscodeTmpDir      string
	PlayTokenKey         [32]byte
}

func LoadConfig() *Config {
	loadDotEnv(".env")
	loadDotEnv("../.env")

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

	ttl, err := time.ParseDuration(getEnv("S3_PRESIGN_TTL", "2h"))
	if err != nil || ttl <= 0 {
		ttl = 2 * time.Hour
	}

	concurrency, err := strconv.Atoi(getEnv("TRANSCODE_CONCURRENCY", "2"))
	if err != nil || concurrency < 1 {
		concurrency = 2
	}

	threads, err := strconv.Atoi(getEnv("FFMPEG_THREADS", "6"))
	if err != nil || threads < 1 {
		threads = 6
	}

	dataDir := getEnv("DATA_DIR", "./data")
	_ = os.MkdirAll(dataDir, 0o755)

	derivedPrefix := strings.Trim(strings.TrimSpace(getEnv("DERIVED_PREFIX", ".stream-media")), "/")
	if derivedPrefix == "" {
		derivedPrefix = ".stream-media"
	}

	tmpDir := strings.TrimSpace(getEnv("TRANSCODE_TMP_DIR", ""))
	if tmpDir != "" {
		_ = os.MkdirAll(tmpDir, 0o755)
	}

	key := loadOrGenerateTokenKey(dataDir, getEnv("PLAY_TOKEN_SECRET", ""))

	return &Config{
		ListenAddr:           getEnv("LISTEN_ADDR", ":8090"),
		DataDir:              dataDir,
		PublicBaseURL:        strings.TrimRight(strings.TrimSpace(getEnv("PUBLIC_BASE_URL", "")), "/"),
		S3Endpoints:          endpoints,
		S3PublicEndpoint:     publicEP,
		S3Region:             getEnv("S3_REGION", "us-east-1"),
		S3UsePathStyle:       getEnvBool("S3_USE_PATH_STYLE", true),
		S3PresignTTL:         ttl,
		DerivedPrefix:        derivedPrefix,
		TranscodeConcurrency: concurrency,
		FFmpegThreads:        threads,
		TranscodeTmpDir:      tmpDir,
		PlayTokenKey:         key,
	}
}

func (c *Config) DBPath() string {
	return filepath.Join(c.DataDir, "stream_gateway.db")
}

func loadOrGenerateTokenKey(dataDir, envSecret string) [32]byte {
	if envSecret != "" {
		return sha256.Sum256([]byte(envSecret))
	}
	secretFile := filepath.Join(dataDir, ".play_token_secret")
	if raw, err := os.ReadFile(secretFile); err == nil {
		s := strings.TrimSpace(string(raw))
		if len(s) >= 32 {
			return sha256.Sum256([]byte(s))
		}
	}
	buf := make([]byte, 32)
	_, _ = rand.Read(buf)
	hexKey := hex.EncodeToString(buf)
	_ = os.WriteFile(secretFile, []byte(hexKey+"\n"), 0o600)
	return sha256.Sum256([]byte(hexKey))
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
