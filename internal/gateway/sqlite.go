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

type Rendition struct {
	Label    string `json:"label"`        // original, 1080p, 720p, 360p
	Height   int    `json:"height"`       // pixel height (even)
	BitrateK int    `json:"bitrate_kbps"` // target video bitrate in kbps
}

type StreamState struct {
	Mode         string      `json:"mode"` // remux, h264, h265
	Status       string      `json:"status"`
	Progress     int         `json:"progress"`
	Encoder      string      `json:"encoder,omitempty"`
	Resolutions  []string    `json:"resolutions,omitempty"`
	Renditions   []Rendition `json:"renditions,omitempty"`
	DerivedBytes int64       `json:"derived_bytes"`
	EncodeSec    float64     `json:"encode_sec"`
	Error        string      `json:"error,omitempty"`
	UpdatedAt    string      `json:"updated_at,omitempty"`
}

type MediaRecord struct {
	ID            string                  `json:"id"`
	Bucket        string                  `json:"bucket"`
	ObjectKey     string                  `json:"object_key"`
	ETag          string                  `json:"etag"`
	SizeBytes     int64                   `json:"size_bytes"`
	ContentType   string                  `json:"content_type"`
	LastModified  time.Time               `json:"last_modified"`
	Duration      float64                 `json:"duration"`
	Width         int                     `json:"width"`
	Height        int                     `json:"height"`
	VideoCodec    string                  `json:"video_codec"`
	AudioCodec    string                  `json:"audio_codec"`
	PixFmt        string                  `json:"pix_fmt"`
	Bitrate       int64                   `json:"bitrate"`
	CanDirectPlay bool                    `json:"can_direct_play"`
	Subtitles     []probe.SubtitleTrack   `json:"subtitles"`
	HasThumb      bool                    `json:"has_thumb"`
	CMAFStatus    string                  `json:"cmaf_status"` // aggregate: none, queued, running, ready, failed
	CMAFMode      string                  `json:"cmaf_mode"`   // latest or primary ready mode
	CMAFProgress  int                     `json:"cmaf_progress"`
	CMAFError     string                  `json:"cmaf_error,omitempty"`
	DerivedBytes  int64                   `json:"derived_bytes"`
	EncodeSec     float64                 `json:"encode_sec"`
	Streams       map[string]StreamState  `json:"streams"`
	UpdatedAt     time.Time               `json:"updated_at"`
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
		streams_json TEXT NOT NULL DEFAULT '{}',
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

	// Auto-migrate existing DBs created before streams_json existed
	_, _ = db.Exec(`ALTER TABLE media_items ADD COLUMN streams_json TEXT NOT NULL DEFAULT '{}'`)

	// Reset any in-progress jobs interrupted by restart
	_, _ = db.Exec(`UPDATE media_items SET cmaf_status = 'none', cmaf_progress = 0 WHERE cmaf_status IN ('queued', 'running')`)
	d := &DB{db: db}
	d.resetStaleStreams()
	return d, nil
}

func (d *DB) resetStaleStreams() {
	rows, err := d.db.Query(`SELECT id, streams_json FROM media_items`)
	if err != nil {
		return
	}
	defer rows.Close()

	type fix struct {
		id  string
		raw string
	}
	var fixes []fix
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			continue
		}
		m := map[string]StreamState{}
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			continue
		}
		changed := false
		for k, st := range m {
			if st.Status == "queued" || st.Status == "running" {
				st.Status = "none"
				st.Progress = 0
				m[k] = st
				changed = true
			}
		}
		if changed {
			b, _ := json.Marshal(m)
			fixes = append(fixes, fix{id: id, raw: string(b)})
		}
	}
	for _, f := range fixes {
		_, _ = d.db.Exec(`UPDATE media_items SET streams_json = ? WHERE id = ?`, f.raw, f.id)
	}
}

func (d *DB) Close() error { return d.db.Close() }

func (d *DB) Upsert(m *MediaRecord) error {
	now := time.Now().UTC().Format(time.RFC3339)
	subsBytes, _ := json.Marshal(m.Subtitles)
	if len(subsBytes) == 0 || string(subsBytes) == "null" {
		subsBytes = []byte("[]")
	}
	streams := m.Streams
	if streams == nil {
		streams = map[string]StreamState{}
	}
	streamsBytes, _ := json.Marshal(streams)
	if len(streamsBytes) == 0 || string(streamsBytes) == "null" {
		streamsBytes = []byte("{}")
	}
	if m.CMAFStatus == "" {
		m.CMAFStatus = "none"
	}

	_, err := d.db.Exec(`
		INSERT INTO media_items (
			id, bucket, object_key, etag, size_bytes, content_type, last_modified,
			duration, width, height, video_codec, audio_codec, pix_fmt, bitrate,
			can_direct_play, subtitles_json, has_thumb,
			cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, streams_json, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
			streams_json = CASE WHEN excluded.etag != media_items.etag THEN excluded.streams_json
			                    WHEN excluded.streams_json != '{}' THEN excluded.streams_json
			                    ELSE media_items.streams_json END,
			updated_at = excluded.updated_at
	`,
		m.ID, m.Bucket, m.ObjectKey, m.ETag, m.SizeBytes, m.ContentType, m.LastModified.UTC().Format(time.RFC3339),
		m.Duration, m.Width, m.Height, m.VideoCodec, m.AudioCodec, m.PixFmt, m.Bitrate,
		b2i(m.CanDirectPlay), string(subsBytes), b2i(m.HasThumb),
		m.CMAFStatus, m.CMAFMode, m.CMAFProgress, m.CMAFError, m.DerivedBytes, m.EncodeSec, string(streamsBytes), now,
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
		       cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, streams_json, updated_at
		FROM media_items WHERE id = ?
	`, id)
	var m MediaRecord
	var lastMod, updAt, subsJSON, streamsJSON string
	var canDir, hasThumb int
	err := row.Scan(
		&m.ID, &m.Bucket, &m.ObjectKey, &m.ETag, &m.SizeBytes, &m.ContentType, &lastMod,
		&m.Duration, &m.Width, &m.Height, &m.VideoCodec, &m.AudioCodec, &m.PixFmt, &m.Bitrate,
		&canDir, &subsJSON, &hasThumb,
		&m.CMAFStatus, &m.CMAFMode, &m.CMAFProgress, &m.CMAFError, &m.DerivedBytes, &m.EncodeSec, &streamsJSON, &updAt,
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
	if err := json.Unmarshal([]byte(streamsJSON), &m.Streams); err != nil || m.Streams == nil {
		m.Streams = map[string]StreamState{}
	}
	// Backfill streams map from legacy columns if empty
	if len(m.Streams) == 0 && m.CMAFStatus == "ready" && m.CMAFMode != "" {
		m.Streams[m.CMAFMode] = StreamState{
			Mode:         m.CMAFMode,
			Status:       "ready",
			Progress:     100,
			DerivedBytes: m.DerivedBytes,
			EncodeSec:    m.EncodeSec,
		}
	}
	return &m, nil
}

func (d *DB) SetHasThumb(bucket, etag string, has bool) error {
	_, err := d.db.Exec(`UPDATE media_items SET has_thumb = ?, updated_at = ? WHERE bucket = ? AND etag = ?`,
		b2i(has), time.Now().UTC().Format(time.RFC3339), bucket, etag)
	return err
}

func (d *DB) UpdateStreamState(bucket, etag string, st StreamState) (map[string]StreamState, error) {
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	var raw string
	err := d.db.QueryRow(`SELECT streams_json FROM media_items WHERE bucket = ? AND etag = ? LIMIT 1`, bucket, etag).Scan(&raw)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	smap := map[string]StreamState{}
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &smap)
	}
	smap[st.Mode] = st
	return smap, d.writeStreamsAggregate(bucket, etag, smap, st.Mode)
}

func (d *DB) RemoveStreamState(bucket, etag, mode string) (map[string]StreamState, error) {
	var raw string
	err := d.db.QueryRow(`SELECT streams_json FROM media_items WHERE bucket = ? AND etag = ? LIMIT 1`, bucket, etag).Scan(&raw)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	smap := map[string]StreamState{}
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &smap)
	}
	delete(smap, mode)
	return smap, d.writeStreamsAggregate(bucket, etag, smap, "")
}

func (d *DB) writeStreamsAggregate(bucket, etag string, smap map[string]StreamState, preferredMode string) error {
	aggStatus := "none"
	aggMode := preferredMode
	aggProgress := 0
	aggErr := ""
	var totalBytes int64
	var lastEncodeSec float64
	anyReady, anyRunning, anyQueued := false, false, false

	for _, mode := range []string{"h264", "h265", "remux"} {
		st, ok := smap[mode]
		if !ok {
			continue
		}
		if st.DerivedBytes > 0 {
			totalBytes += st.DerivedBytes
		}
		switch st.Status {
		case "ready":
			anyReady = true
			if aggMode == "" || smap[aggMode].Status != "ready" {
				aggMode = mode
			}
			if st.EncodeSec > 0 {
				lastEncodeSec = st.EncodeSec
			}
		case "running":
			anyRunning = true
			if st.Progress > aggProgress {
				aggProgress = st.Progress
			}
		case "queued":
			anyQueued = true
		case "failed":
			if aggErr == "" {
				aggErr = st.Error
			}
		}
	}

	switch {
	case anyRunning:
		aggStatus = "running"
	case anyQueued && !anyReady:
		aggStatus = "queued"
	case anyReady:
		aggStatus = "ready"
		aggProgress = 100
		aggErr = ""
	case aggErr != "":
		aggStatus = "failed"
	default:
		aggMode = ""
	}

	b, _ := json.Marshal(smap)
	_, err := d.db.Exec(`
		UPDATE media_items
		SET streams_json = ?, cmaf_status = ?, cmaf_mode = ?, cmaf_progress = ?, cmaf_error = ?,
		    derived_bytes = ?, encode_sec = ?, updated_at = ?
		WHERE bucket = ? AND etag = ?
	`, string(b), aggStatus, aggMode, aggProgress, aggErr, totalBytes, lastEncodeSec, time.Now().UTC().Format(time.RFC3339), bucket, etag)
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
