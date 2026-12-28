package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"s3-stream-gateway/internal/probe"
)

type Rendition struct {
	Label    string `json:"label"`        // original, 1080p, 720p, 360p
	Height   int    `json:"height"`       // pixel height (even)
	BitrateK int    `json:"bitrate_kbps"` // target video bitrate in kbps
}

type StreamState struct {
	Mode         string      `json:"mode"` // remux, h264, h265
	Status       string      `json:"status"`
	Progress     int         `json:"progress"`
	Rev          string      `json:"rev,omitempty"` // immutable revision subdir (e.g. r_a1b2c3d4e5f6); empty = legacy unversioned layout
	Encoder      string      `json:"encoder,omitempty"`
	WorkerID     string      `json:"worker_id,omitempty"`
	Resolutions  []string    `json:"resolutions,omitempty"`
	Renditions   []Rendition `json:"renditions,omitempty"`
	DerivedBytes int64       `json:"derived_bytes"`
	EncodeSec    float64     `json:"encode_sec"`
	Error        string      `json:"error,omitempty"`
	UpdatedAt    string      `json:"updated_at,omitempty"`
}

type MediaRecord struct {
	ID            string                 `json:"id"`
	Bucket        string                 `json:"bucket"`
	ObjectKey     string                 `json:"object_key"`
	ETag          string                 `json:"etag"`
	SizeBytes     int64                  `json:"size_bytes"`
	ContentType   string                 `json:"content_type"`
	LastModified  time.Time              `json:"last_modified"`
	Duration      float64                `json:"duration"`
	Width         int                    `json:"width"`
	Height        int                    `json:"height"`
	VideoCodec    string                 `json:"video_codec"`
	AudioCodec    string                 `json:"audio_codec"`
	PixFmt        string                 `json:"pix_fmt"`
	Bitrate       int64                  `json:"bitrate"`
	CanDirectPlay bool                   `json:"can_direct_play"`
	Subtitles     []probe.SubtitleTrack  `json:"subtitles"`
	HasThumb      bool                   `json:"has_thumb"`
	CMAFStatus    string                 `json:"cmaf_status"` // aggregate: none, queued, running, ready, failed
	CMAFMode      string                 `json:"cmaf_mode"`   // latest or primary ready mode
	CMAFProgress  int                    `json:"cmaf_progress"`
	CMAFError     string                 `json:"cmaf_error,omitempty"`
	DerivedBytes  int64                  `json:"derived_bytes"`
	EncodeSec     float64                `json:"encode_sec"`
	Streams       map[string]StreamState `json:"streams"`
	UpdatedAt     time.Time              `json:"updated_at"`
}

type ProgressRecord struct {
	MediaID   string    `json:"media_id"`
	ViewerID  string    `json:"viewer_id"`
	Position  float64   `json:"position"`
	Duration  float64   `json:"duration"`
	UpdatedAt time.Time `json:"updated_at"`
}

type TranscodeJobRecord struct {
	ID           string      `json:"id"`
	Bucket       string      `json:"bucket"`
	ObjectKey    string      `json:"object_key"`
	ETag         string      `json:"etag"`
	Mode         string      `json:"mode"`
	Resolutions  []string    `json:"resolutions"`
	Renditions   []Rendition `json:"renditions"`
	Status       string      `json:"status"` // queued, running, ready, failed
	Progress     int         `json:"progress"`
	Encoder      string      `json:"encoder,omitempty"`
	DerivedBytes int64       `json:"derived_bytes"`
	EncodeSec    float64     `json:"encode_sec"`
	Error        string      `json:"error,omitempty"`
	WorkerID     string      `json:"worker_id,omitempty"`
	Attempt      int         `json:"attempt"`
	MaxAttempts  int         `json:"max_attempts"`
	Priority     int         `json:"priority"`
	CredCipher   string      `json:"-"` // AES-256-GCM ephemeral ciphertext; never exposed in JSON
	LeaseUntil   *time.Time  `json:"lease_until,omitempty"`
	CreatedAt    time.Time   `json:"created_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
}

type JobQueueStats struct {
	Queued        int `json:"queued"`
	Running       int `json:"running"`
	ActiveWorkers int `json:"active_workers"`
}

type Store interface {
	Backend() string // "postgres" | "sqlite"
	Ping(ctx context.Context) error
	Close() error

	Upsert(m *MediaRecord) error
	Get(bucket, key string) (*MediaRecord, error)
	GetByID(id string) (*MediaRecord, error)
	SetHasThumb(bucket, etag string, has bool) error
	UpdateStreamState(bucket, etag string, st StreamState) (map[string]StreamState, error)
	RemoveStreamState(bucket, etag, mode string) (map[string]StreamState, error)
	Delete(id string) error
	CountByETag(bucket, etag string) (int, error)

	SaveProgress(mediaID, viewerID string, position, duration float64) error
	GetProgress(mediaID, viewerID string) (*ProgressRecord, error)

	EnqueueJob(ctx context.Context, job *TranscodeJobRecord) (enqueued bool, existing *TranscodeJobRecord, err error)
	ClaimNextJob(ctx context.Context, workerID string, lease time.Duration) (*TranscodeJobRecord, error)
	HeartbeatJob(ctx context.Context, jobID, workerID string, attempt int, lease time.Duration, progress int, encodeSec float64, encoder string) (stillOwned bool, err error)
	CompleteJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, derivedBytes int64, encodeSec float64) (completed bool, err error)
	FailJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, encodeSec float64, errMsg string, retryable bool, retryDelay time.Duration) (requeued bool, err error)
	ReclaimExpiredJobs(ctx context.Context) (requeued int, failed int, err error)
	CancelActiveJobs(ctx context.Context, bucket, etag, mode string) error
	CountActiveJobsByBucket(ctx context.Context, bucket string) (int, error)
	QueueStats(ctx context.Context) (JobQueueStats, error)
}

func OpenStore(cfg *Config) (Store, error) {
	if strings.TrimSpace(cfg.DatabaseURL) != "" {
		return OpenPGStore(cfg.DatabaseURL)
	}
	return OpenDB(cfg.DBPath())
}

func MakeMediaID(bucket, key string) string {
	sum := sha256.Sum256([]byte(bucket + "/" + key))
	return hex.EncodeToString(sum[:8])
}

func NewJobID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "job_" + hex.EncodeToString(b)
}

func NewRevID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return "r_" + hex.EncodeToString(b)
}

// StreamSubPath returns the relative derived path for a codec mode and optional immutable revision.
func StreamSubPath(mode, rev string) string {
	base := ModeSubDir(mode)
	rev = strings.Trim(strings.TrimSpace(rev), "/")
	if rev == "" {
		return base
	}
	return base + "/" + rev
}

func sanitizeLogValue(s string) string {
	r := strings.NewReplacer("\r", "\\r", "\n", "\\n", "\t", "\\t")
	return r.Replace(s)
}

func JobActiveKey(bucket, etag, mode string) string {
	return bucket + ":" + etag + ":" + NormalizeMode(mode)
}

type streamAggregate struct {
	Status       string
	Mode         string
	Progress     int
	Error        string
	DerivedBytes int64
	EncodeSec    float64
}

func computeStreamAggregate(smap map[string]StreamState, preferredMode string) streamAggregate {
	agg := streamAggregate{
		Status: "none",
		Mode:   preferredMode,
	}
	anyReady, anyRunning, anyQueued := false, false, false

	for _, mode := range []string{"h264", "h265", "remux"} {
		st, ok := smap[mode]
		if !ok {
			continue
		}
		if st.DerivedBytes > 0 {
			agg.DerivedBytes += st.DerivedBytes
		}
		switch st.Status {
		case "ready":
			anyReady = true
			if agg.Mode == "" || smap[agg.Mode].Status != "ready" {
				agg.Mode = mode
			}
			if st.EncodeSec > 0 {
				agg.EncodeSec = st.EncodeSec
			}
		case "running":
			anyRunning = true
			if st.Progress > agg.Progress {
				agg.Progress = st.Progress
			}
		case "queued":
			anyQueued = true
		case "failed":
			if agg.Error == "" {
				agg.Error = st.Error
			}
		}
	}

	switch {
	case anyRunning:
		agg.Status = "running"
	case anyQueued && !anyReady:
		agg.Status = "queued"
	case anyReady:
		agg.Status = "ready"
		agg.Progress = 100
		agg.Error = ""
	case agg.Error != "":
		agg.Status = "failed"
	default:
		agg.Mode = ""
	}
	return agg
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "unique constraint") ||
		strings.Contains(s, "duplicate key value") ||
		strings.Contains(s, "sqlstate 23505")
}
