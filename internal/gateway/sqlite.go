package gateway

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"s3-stream-gateway/internal/probe"
)

type MediaRecord struct {
	ID            string                `json:"id"`
	Bucket        string                `json:"bucket"`
	ObjectKey     string                `json:"object_key"`
	ETag          string                `json:"etag"`
	SizeBytes     int64                 `json:"size_bytes"`
	ContentType   string                `json:"content_type"`
	LastModified  time.Time             `json:"last_modified"`
	Duration      float64               `json:"duration"`
	Width         int                   `json:"width"`
	Height        int                   `json:"height"`
	VideoCodec    string                `json:"video_codec"`
	AudioCodec    string                `json:"audio_codec"`
	PixFmt        string                `json:"pix_fmt"`
	Bitrate       int64                 `json:"bitrate"`
	CanDirectPlay bool                  `json:"can_direct_play"`
	Subtitles     []probe.SubtitleTrack `json:"subtitles"`
	HasThumb      bool                  `json:"has_thumb"`
	CMAFStatus    string                `json:"cmaf_status"` // none, queued, running, ready, failed
	CMAFMode      string                `json:"cmaf_mode"`   // "", remux, h264
	CMAFProgress  int                   `json:"cmaf_progress"`
	CMAFError     string                `json:"cmaf_error,omitempty"`
	DerivedBytes  int64                 `json:"derived_bytes"`
	EncodeSec     float64               `json:"encode_sec"`
	UpdatedAt     time.Time             `json:"updated_at"`
}

type ProgressRecord struct {
	MediaID   string    `json:"media_id"`
	ViewerID  string    `json:"viewer_id"`
	Position  float64   `json:"position"`
	Duration  float64   `json:"duration"`
	UpdatedAt time.Time `json:"updated_at"`
}

type DB struct {
	db *sql.DB
}

func MakeMediaID(bucket, key string) string {
	sum := sha256.Sum256([]byte(bucket + "/" + key))
	return hex.EncodeToString(sum[:8])
}

func OpenDB(dbPath string) (*DB, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)

	for _, p := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA foreign_keys=ON;",
	} {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("pragma %s: %w", p, err)
		}
	}

	schema := `
	CREATE TABLE IF NOT EXISTS media_items (
		id TEXT PRIMARY KEY,
		bucket TEXT NOT NULL,
		object_key TEXT NOT NULL,
		etag TEXT NOT NULL,
		size_bytes INTEGER NOT NULL DEFAULT 0,
		content_type TEXT NOT NULL DEFAULT '',
		last_modified TEXT NOT NULL,
		duration REAL NOT NULL DEFAULT 0,
		width INTEGER NOT NULL DEFAULT 0,
		height INTEGER NOT NULL DEFAULT 0,
		video_codec TEXT NOT NULL DEFAULT '',
		audio_codec TEXT NOT NULL DEFAULT '',
		pix_fmt TEXT NOT NULL DEFAULT '',
		bitrate INTEGER NOT NULL DEFAULT 0,
		can_direct_play INTEGER NOT NULL DEFAULT 0,
		subtitles_json TEXT NOT NULL DEFAULT '[]',
		has_thumb INTEGER NOT NULL DEFAULT 0,
		cmaf_status TEXT NOT NULL DEFAULT 'none',
		cmaf_mode TEXT NOT NULL DEFAULT '',
		cmaf_progress INTEGER NOT NULL DEFAULT 0,
		cmaf_error TEXT NOT NULL DEFAULT '',
		derived_bytes INTEGER NOT NULL DEFAULT 0,
		encode_sec REAL NOT NULL DEFAULT 0,
		updated_at TEXT NOT NULL,
		UNIQUE(bucket, object_key)
	);
	CREATE INDEX IF NOT EXISTS idx_gw_bucket_etag ON media_items(bucket, etag);

	CREATE TABLE IF NOT EXISTS watch_progress (
		media_id TEXT NOT NULL,
		viewer_id TEXT NOT NULL DEFAULT 'default',
		position REAL NOT NULL DEFAULT 0,
		duration REAL NOT NULL DEFAULT 0,
		updated_at TEXT NOT NULL,
		PRIMARY KEY (media_id, viewer_id),
		FOREIGN KEY (media_id) REFERENCES media_items(id) ON DELETE CASCADE
	);
	`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init gateway schema: %w", err)
	}

	// Reset any in-progress jobs interrupted by restart
	_, _ = db.Exec(`UPDATE media_items SET cmaf_status = 'none', cmaf_progress = 0 WHERE cmaf_status IN ('queued', 'running')`)
	return &DB{db: db}, nil
}

func (d *DB) Close() error { return d.db.Close() }

func (d *DB) Upsert(m *MediaRecord) error {
	now := time.Now().UTC().Format(time.RFC3339)
	subsBytes, _ := json.Marshal(m.Subtitles)
	if len(subsBytes) == 0 || string(subsBytes) == "null" {
		subsBytes = []byte("[]")
	}
	if m.CMAFStatus == "" {
		m.CMAFStatus = "none"
	}

	_, err := d.db.Exec(`
		INSERT INTO media_items (
			id, bucket, object_key, etag, size_bytes, content_type, last_modified,
			duration, width, height, video_codec, audio_codec, pix_fmt, bitrate,
			can_direct_play, subtitles_json, has_thumb,
			cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			etag = excluded.etag,
			size_bytes = excluded.size_bytes,
			content_type = CASE WHEN excluded.content_type != '' THEN excluded.content_type ELSE media_items.content_type END,
			last_modified = excluded.last_modified,
			duration = excluded.duration,
			width = excluded.width,
			height = excluded.height,
			video_codec = excluded.video_codec,
			audio_codec = excluded.audio_codec,
			pix_fmt = excluded.pix_fmt,
			bitrate = excluded.bitrate,
			can_direct_play = excluded.can_direct_play,
			subtitles_json = excluded.subtitles_json,
			has_thumb = CASE WHEN excluded.has_thumb = 1 THEN 1 ELSE media_items.has_thumb END,
			cmaf_status = CASE WHEN excluded.etag != media_items.etag THEN excluded.cmaf_status
			                   WHEN excluded.cmaf_status != 'none' THEN excluded.cmaf_status
			                   ELSE media_items.cmaf_status END,
			cmaf_mode = CASE WHEN excluded.etag != media_items.etag THEN excluded.cmaf_mode
			                 WHEN excluded.cmaf_mode != '' THEN excluded.cmaf_mode
			                 ELSE media_items.cmaf_mode END,
			cmaf_progress = CASE WHEN excluded.etag != media_items.etag THEN excluded.cmaf_progress
			                     WHEN excluded.cmaf_status = 'ready' THEN 100
			                     ELSE media_items.cmaf_progress END,
			derived_bytes = CASE WHEN excluded.derived_bytes > 0 THEN excluded.derived_bytes ELSE media_items.derived_bytes END,
			encode_sec = CASE WHEN excluded.encode_sec > 0 THEN excluded.encode_sec ELSE media_items.encode_sec END,
			updated_at = excluded.updated_at
	`,
		m.ID, m.Bucket, m.ObjectKey, m.ETag, m.SizeBytes, m.ContentType, m.LastModified.UTC().Format(time.RFC3339),
		m.Duration, m.Width, m.Height, m.VideoCodec, m.AudioCodec, m.PixFmt, m.Bitrate,
		b2i(m.CanDirectPlay), string(subsBytes), b2i(m.HasThumb),
		m.CMAFStatus, m.CMAFMode, m.CMAFProgress, m.CMAFError, m.DerivedBytes, m.EncodeSec, now,
	)
	return err
}

func (d *DB) Get(bucket, key string) (*MediaRecord, error) {
	return d.GetByID(MakeMediaID(bucket, key))
}

func (d *DB) GetByID(id string) (*MediaRecord, error) {
	row := d.db.QueryRow(`
		SELECT id, bucket, object_key, etag, size_bytes, content_type, last_modified,
		       duration, width, height, video_codec, audio_codec, pix_fmt, bitrate,
		       can_direct_play, subtitles_json, has_thumb,
		       cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, updated_at
		FROM media_items WHERE id = ?
	`, id)
	var m MediaRecord
	var lastMod, updAt, subsJSON string
	var canDir, hasThumb int
	err := row.Scan(
		&m.ID, &m.Bucket, &m.ObjectKey, &m.ETag, &m.SizeBytes, &m.ContentType, &lastMod,
		&m.Duration, &m.Width, &m.Height, &m.VideoCodec, &m.AudioCodec, &m.PixFmt, &m.Bitrate,
		&canDir, &subsJSON, &hasThumb,
		&m.CMAFStatus, &m.CMAFMode, &m.CMAFProgress, &m.CMAFError, &m.DerivedBytes, &m.EncodeSec, &updAt,
	)
	if err != nil {
		return nil, err
	}
	m.CanDirectPlay = canDir == 1
	m.HasThumb = hasThumb == 1
	m.LastModified, _ = time.Parse(time.RFC3339, lastMod)
	m.UpdatedAt, _ = time.Parse(time.RFC3339, updAt)
	if err := json.Unmarshal([]byte(subsJSON), &m.Subtitles); err != nil || m.Subtitles == nil {
		m.Subtitles = []probe.SubtitleTrack{}
	}
	return &m, nil
}

func (d *DB) SetHasThumb(bucket, etag string, has bool) error {
	_, err := d.db.Exec(`UPDATE media_items SET has_thumb = ?, updated_at = ? WHERE bucket = ? AND etag = ?`,
		b2i(has), time.Now().UTC().Format(time.RFC3339), bucket, etag)
	return err
}

func (d *DB) UpdateCMAF(bucket, etag, status, mode string, progress int, derivedBytes int64, encodeSec float64, errMsg string) error {
	_, err := d.db.Exec(`
		UPDATE media_items
		SET cmaf_status = ?, cmaf_mode = ?, cmaf_progress = ?, derived_bytes = ?, encode_sec = ?, cmaf_error = ?, updated_at = ?
		WHERE bucket = ? AND etag = ?
	`, status, mode, progress, derivedBytes, encodeSec, errMsg, time.Now().UTC().Format(time.RFC3339), bucket, etag)
	return err
}

func (d *DB) Delete(id string) error {
	_, err := d.db.Exec(`DELETE FROM media_items WHERE id = ?`, id)
	return err
}

func (d *DB) CountByETag(bucket, etag string) (int, error) {
	var n int
	err := d.db.QueryRow(`SELECT COUNT(1) FROM media_items WHERE bucket = ? AND etag = ?`, bucket, etag).Scan(&n)
	return n, err
}

func (d *DB) SaveProgress(mediaID, viewerID string, position, duration float64) error {
	if viewerID == "" {
		viewerID = "default"
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := d.db.Exec(`
		INSERT INTO watch_progress (media_id, viewer_id, position, duration, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(media_id, viewer_id) DO UPDATE SET
			position = excluded.position,
			duration = CASE WHEN excluded.duration > 0 THEN excluded.duration ELSE watch_progress.duration END,
			updated_at = excluded.updated_at
	`, mediaID, viewerID, position, duration, now)
	return err
}

func (d *DB) GetProgress(mediaID, viewerID string) (*ProgressRecord, error) {
	if viewerID == "" {
		viewerID = "default"
	}
	var p ProgressRecord
	var upd string
	err := d.db.QueryRow(`SELECT media_id, viewer_id, position, duration, updated_at FROM watch_progress WHERE media_id = ? AND viewer_id = ?`,
		mediaID, viewerID).Scan(&p.MediaID, &p.ViewerID, &p.Position, &p.Duration, &upd)
	if err == sql.ErrNoRows {
		return &ProgressRecord{MediaID: mediaID, ViewerID: viewerID}, nil
	}
	if err != nil {
		return nil, err
	}
	p.UpdatedAt, _ = time.Parse(time.RFC3339, upd)
	return &p, nil
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
