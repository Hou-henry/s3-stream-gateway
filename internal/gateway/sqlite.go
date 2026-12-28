package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"s3-stream-gateway/internal/probe"
)

type DB struct {
	db *sql.DB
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

	CREATE TABLE IF NOT EXISTS transcode_jobs (
		id TEXT PRIMARY KEY,
		bucket TEXT NOT NULL,
		object_key TEXT NOT NULL,
		etag TEXT NOT NULL,
		mode TEXT NOT NULL,
		resolutions_json TEXT NOT NULL DEFAULT '[]',
		renditions_json TEXT NOT NULL DEFAULT '[]',
		status TEXT NOT NULL DEFAULT 'queued',
		progress INTEGER NOT NULL DEFAULT 0,
		encoder TEXT NOT NULL DEFAULT '',
		derived_bytes INTEGER NOT NULL DEFAULT 0,
		encode_sec REAL NOT NULL DEFAULT 0,
		error TEXT NOT NULL DEFAULT '',
		worker_id TEXT NOT NULL DEFAULT '',
		attempt INTEGER NOT NULL DEFAULT 0,
		max_attempts INTEGER NOT NULL DEFAULT 3,
		priority INTEGER NOT NULL DEFAULT 0,
		cred_cipher TEXT NOT NULL DEFAULT '',
		active_key TEXT,
		lease_until TEXT,
		next_run_at TEXT NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	);
	CREATE UNIQUE INDEX IF NOT EXISTS uq_gw_sqlite_active_key
		ON transcode_jobs(active_key) WHERE active_key IS NOT NULL;
	`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init gateway schema: %w", err)
	}

	_, _ = db.Exec(`ALTER TABLE media_items ADD COLUMN streams_json TEXT NOT NULL DEFAULT '{}'`)

	// In single-node SQLite mode, requeue interrupted running jobs instead of losing pending work
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, _ = db.Exec(`UPDATE transcode_jobs SET status = 'queued', worker_id = '', lease_until = NULL, progress = 0, error = 'requeued after single-node restart', next_run_at = ?, updated_at = ? WHERE status = 'running'`, now, now)
	_, _ = db.Exec(`UPDATE media_items SET cmaf_status = 'queued', cmaf_progress = 0 WHERE cmaf_status = 'running'`)
	d := &DB{db: db}
	d.resetStaleStreams()
	return d, nil
}

func (d *DB) Backend() string                { return "sqlite" }
func (d *DB) Ping(ctx context.Context) error { return d.db.PingContext(ctx) }
func (d *DB) Close() error                   { return d.db.Close() }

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
			if st.Status == "running" {
				st.Status = "queued"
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
	if st.Rev == "" && st.Status != "ready" {
		if prev, ok := smap[st.Mode]; ok && prev.Rev != "" {
			st.Rev = prev.Rev
		}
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
	agg := computeStreamAggregate(smap, preferredMode)
	b, _ := json.Marshal(smap)
	_, err := d.db.Exec(`
		UPDATE media_items
		SET streams_json = ?, cmaf_status = ?, cmaf_mode = ?, cmaf_progress = ?, cmaf_error = ?,
		    derived_bytes = ?, encode_sec = ?, updated_at = ?
		WHERE bucket = ? AND etag = ?
	`, string(b), agg.Status, agg.Mode, agg.Progress, agg.Error, agg.DerivedBytes, agg.EncodeSec, time.Now().UTC().Format(time.RFC3339), bucket, etag)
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

// ---- SQLite Job Queue (single-node parity with PGStore) ----

func (d *DB) EnqueueJob(ctx context.Context, job *TranscodeJobRecord) (bool, *TranscodeJobRecord, error) {
	if job.ID == "" {
		job.ID = NewJobID()
	}
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}
	resJSON, _ := json.Marshal(job.Resolutions)
	rendJSON, _ := json.Marshal(job.Renditions)
	activeKey := JobActiveKey(job.Bucket, job.ETag, job.Mode)
	now := time.Now().UTC().Format(time.RFC3339Nano)

	_, err := d.db.ExecContext(ctx, `
		INSERT INTO transcode_jobs (
			id, bucket, object_key, etag, mode, resolutions_json, renditions_json,
			status, progress, encoder, max_attempts, priority, cred_cipher, active_key,
			next_run_at, created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,'queued',0,?,?,?,?,?,?,?,?)
	`, job.ID, job.Bucket, job.ObjectKey, job.ETag, job.Mode, string(resJSON), string(rendJSON),
		job.Encoder, job.MaxAttempts, job.Priority, job.CredCipher, activeKey, now, now, now)
	if err != nil {
		if isUniqueViolation(err) {
			row := d.db.QueryRowContext(ctx, `
				SELECT id, bucket, object_key, etag, mode, resolutions_json, renditions_json,
				       status, progress, encoder, derived_bytes, encode_sec, error,
				       worker_id, attempt, max_attempts, priority, cred_cipher, lease_until, created_at, updated_at
				FROM transcode_jobs WHERE active_key = ? LIMIT 1
			`, activeKey)
			existing, gerr := scanSQLiteJob(row)
			return false, existing, gerr
		}
		return false, nil, err
	}
	job.Status = "queued"
	job.CreatedAt = time.Now().UTC()
	job.UpdatedAt = job.CreatedAt
	return true, job, nil
}

func (d *DB) ClaimNextJob(ctx context.Context, workerID string, lease time.Duration) (*TranscodeJobRecord, error) {
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	leaseStr := now.Add(lease).Format(time.RFC3339Nano)

	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	err = tx.QueryRowContext(ctx, `
		SELECT id FROM transcode_jobs
		WHERE status = 'queued' AND next_run_at <= ?
		ORDER BY priority DESC, created_at ASC
		LIMIT 1
	`, nowStr).Scan(&id)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'running', worker_id = ?, attempt = attempt + 1,
		    lease_until = ?, progress = CASE WHEN progress < 1 THEN 1 ELSE progress END,
		    error = '', updated_at = ?
		WHERE id = ?
	`, workerID, leaseStr, nowStr, id); err != nil {
		return nil, err
	}
	row := tx.QueryRowContext(ctx, `
		SELECT id, bucket, object_key, etag, mode, resolutions_json, renditions_json,
		       status, progress, encoder, derived_bytes, encode_sec, error,
		       worker_id, attempt, max_attempts, priority, cred_cipher, lease_until, created_at, updated_at
		FROM transcode_jobs WHERE id = ?
	`, id)
	job, err := scanSQLiteJob(row)
	if err != nil {
		return nil, err
	}
	return job, tx.Commit()
}

func (d *DB) HeartbeatJob(ctx context.Context, jobID, workerID string, attempt int, lease time.Duration, progress int, encodeSec float64, encoder string) (bool, error) {
	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET lease_until = ?,
		    progress = CASE WHEN ? > progress THEN ? ELSE progress END,
		    encode_sec = CASE WHEN ? > 0 THEN ? ELSE encode_sec END,
		    encoder = CASE WHEN ? != '' THEN ? ELSE encoder END,
		    updated_at = ?
		WHERE id = ? AND worker_id = ? AND attempt = ? AND status = 'running'
	`, now.Add(lease).Format(time.RFC3339Nano), progress, progress, encodeSec, encodeSec, encoder, encoder, now.Format(time.RFC3339Nano), jobID, workerID, attempt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (d *DB) CompleteJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, derivedBytes int64, encodeSec float64) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := d.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'ready', progress = 100,
		    encoder = CASE WHEN ? != '' THEN ? ELSE encoder END,
		    derived_bytes = ?, encode_sec = ?, error = '',
		    active_key = NULL, cred_cipher = '', lease_until = NULL, updated_at = ?
		WHERE id = ? AND worker_id = ? AND attempt = ? AND status = 'running'
	`, encoder, encoder, derivedBytes, encodeSec, now, jobID, workerID, attempt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (d *DB) FailJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, encodeSec float64, errMsg string, retryable bool, retryDelay time.Duration) (bool, error) {
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	var curAttempt, maxAttempts int
	err = tx.QueryRowContext(ctx, `SELECT attempt, max_attempts FROM transcode_jobs WHERE id = ? AND worker_id = ? AND attempt = ? AND status = 'running'`, jobID, workerID, attempt).Scan(&curAttempt, &maxAttempts)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if retryable && curAttempt < maxAttempts {
		res, err := tx.ExecContext(ctx, `
			UPDATE transcode_jobs
			SET status = 'queued', worker_id = '', lease_until = NULL, progress = 0,
			    encoder = CASE WHEN ? != '' THEN ? ELSE encoder END,
			    encode_sec = ?, error = ?, next_run_at = ?, updated_at = ?
			WHERE id = ? AND worker_id = ? AND attempt = ? AND status = 'running'
		`, encoder, encoder, encodeSec, errMsg, now.Add(retryDelay).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), jobID, workerID, attempt)
		if err != nil {
			return false, err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return false, nil
		}
		return true, tx.Commit()
	}

	if _, err = tx.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'failed',
		    encoder = CASE WHEN ? != '' THEN ? ELSE encoder END,
		    encode_sec = ?, error = ?, active_key = NULL, cred_cipher = '', lease_until = NULL, updated_at = ?
		WHERE id = ? AND worker_id = ? AND attempt = ? AND status = 'running'
	`, encoder, encoder, encodeSec, errMsg, now.Format(time.RFC3339Nano), jobID, workerID, attempt); err != nil {
		return false, err
	}
	return false, tx.Commit()
}

func (d *DB) ReclaimExpiredJobs(ctx context.Context) (int, int, error) {
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	rows, err := d.db.QueryContext(ctx, `
		SELECT id, bucket, etag, mode, resolutions_json, renditions_json, encoder, attempt, max_attempts
		FROM transcode_jobs
		WHERE status = 'running' AND (lease_until IS NULL OR lease_until < ?)
	`, nowStr)
	if err != nil {
		return 0, 0, err
	}
	type stale struct {
		id, bucket, etag, mode, resJSON, rendJSON, encoder string
		attempt, maxAttempts                               int
	}
	var items []stale
	for rows.Next() {
		var s stale
		if err := rows.Scan(&s.id, &s.bucket, &s.etag, &s.mode, &s.resJSON, &s.rendJSON, &s.encoder, &s.attempt, &s.maxAttempts); err == nil {
			items = append(items, s)
		}
	}
	rows.Close()

	requeued, failed := 0, 0
	for _, s := range items {
		var res []string
		var rends []Rendition
		_ = json.Unmarshal([]byte(s.resJSON), &res)
		_ = json.Unmarshal([]byte(s.rendJSON), &rends)
		if s.attempt < s.maxAttempts {
			resExec, err := d.db.ExecContext(ctx, `
				UPDATE transcode_jobs
				SET status = 'queued', worker_id = '', lease_until = NULL, progress = 0,
				    error = 'worker lease expired; requeued for failover',
				    next_run_at = ?, updated_at = ?
				WHERE id = ? AND status = 'running'
			`, now.Add(3*time.Second).Format(time.RFC3339Nano), nowStr, s.id)
			if err != nil {
				continue
			}
			if n, _ := resExec.RowsAffected(); n == 0 {
				continue
			}
			_, _ = d.UpdateStreamState(s.bucket, s.etag, StreamState{
				Mode: s.mode, Status: "queued", Progress: 0, Encoder: s.encoder, Resolutions: res, Renditions: rends,
				Error: "worker lease expired; requeued for failover",
			})
			requeued++
		} else {
			resExec, err := d.db.ExecContext(ctx, `
				UPDATE transcode_jobs
				SET status = 'failed', active_key = NULL, cred_cipher = '', lease_until = NULL,
				    error = 'worker lease expired after max attempts', updated_at = ?
				WHERE id = ? AND status = 'running'
			`, nowStr, s.id)
			if err != nil {
				continue
			}
			if n, _ := resExec.RowsAffected(); n == 0 {
				continue
			}
			_, _ = d.UpdateStreamState(s.bucket, s.etag, StreamState{
				Mode: s.mode, Status: "failed", Encoder: s.encoder, Resolutions: res, Renditions: rends,
				Error: "worker lease expired after max attempts",
			})
			failed++
		}
	}
	return requeued, failed, nil
}

func (d *DB) CancelActiveJobs(ctx context.Context, bucket, etag, mode string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if mode == "" || mode == "all" {
		_, err := d.db.ExecContext(ctx, `
			UPDATE transcode_jobs
			SET status = 'failed', active_key = NULL, cred_cipher = '', lease_until = NULL,
			    error = 'cancelled by DELETE /api/derived', updated_at = ?
			WHERE bucket = ? AND etag = ? AND active_key IS NOT NULL
		`, now, bucket, etag)
		return err
	}
	_, err := d.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'failed', active_key = NULL, cred_cipher = '', lease_until = NULL,
		    error = 'cancelled by DELETE /api/derived', updated_at = ?
		WHERE active_key = ?
	`, now, JobActiveKey(bucket, etag, mode))
	return err
}

func (d *DB) CountActiveJobsByBucket(ctx context.Context, bucket string) (int, error) {
	var n int
	err := d.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM transcode_jobs WHERE bucket = ? AND status IN ('queued', 'running')`, bucket).Scan(&n)
	return n, err
}

func (d *DB) QueueStats(ctx context.Context) (JobQueueStats, error) {
	var st JobQueueStats
	_ = d.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM transcode_jobs WHERE status = 'queued'`).Scan(&st.Queued)
	_ = d.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM transcode_jobs WHERE status = 'running'`).Scan(&st.Running)
	_ = d.db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT worker_id) FROM transcode_jobs WHERE status = 'running' AND worker_id != ''`).Scan(&st.ActiveWorkers)
	return st, nil
}

func scanSQLiteJob(row *sql.Row) (*TranscodeJobRecord, error) {
	var j TranscodeJobRecord
	var resJSON, rendJSON, createdStr, updatedStr string
	var leaseStr sql.NullString
	err := row.Scan(
		&j.ID, &j.Bucket, &j.ObjectKey, &j.ETag, &j.Mode, &resJSON, &rendJSON,
		&j.Status, &j.Progress, &j.Encoder, &j.DerivedBytes, &j.EncodeSec, &j.Error,
		&j.WorkerID, &j.Attempt, &j.MaxAttempts, &j.Priority, &j.CredCipher, &leaseStr, &createdStr, &updatedStr,
	)
	if err != nil {
		return nil, err
	}
	j.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	j.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)
	if leaseStr.Valid && leaseStr.String != "" {
		if t, err := time.Parse(time.RFC3339Nano, leaseStr.String); err == nil {
			j.LeaseUntil = &t
		}
	}
	_ = json.Unmarshal([]byte(resJSON), &j.Resolutions)
	_ = json.Unmarshal([]byte(rendJSON), &j.Renditions)
	return &j, nil
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
