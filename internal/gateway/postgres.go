package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"s3-stream-gateway/internal/probe"
)

type PGStore struct {
	db *sql.DB
}

func OpenPGStore(dsn string) (*PGStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	schema := `
	CREATE TABLE IF NOT EXISTS media_items (
		id TEXT PRIMARY KEY,
		bucket TEXT NOT NULL,
		object_key TEXT NOT NULL,
		etag TEXT NOT NULL,
		size_bytes BIGINT NOT NULL DEFAULT 0,
		content_type TEXT NOT NULL DEFAULT '',
		last_modified TIMESTAMPTZ NOT NULL,
		duration DOUBLE PRECISION NOT NULL DEFAULT 0,
		width INTEGER NOT NULL DEFAULT 0,
		height INTEGER NOT NULL DEFAULT 0,
		video_codec TEXT NOT NULL DEFAULT '',
		audio_codec TEXT NOT NULL DEFAULT '',
		pix_fmt TEXT NOT NULL DEFAULT '',
		bitrate BIGINT NOT NULL DEFAULT 0,
		can_direct_play BOOLEAN NOT NULL DEFAULT FALSE,
		subtitles_json TEXT NOT NULL DEFAULT '[]',
		has_thumb BOOLEAN NOT NULL DEFAULT FALSE,
		cmaf_status TEXT NOT NULL DEFAULT 'none',
		cmaf_mode TEXT NOT NULL DEFAULT '',
		cmaf_progress INTEGER NOT NULL DEFAULT 0,
		cmaf_error TEXT NOT NULL DEFAULT '',
		derived_bytes BIGINT NOT NULL DEFAULT 0,
		encode_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
		streams_json TEXT NOT NULL DEFAULT '{}',
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		UNIQUE(bucket, object_key)
	);
	CREATE INDEX IF NOT EXISTS idx_gw_bucket_etag ON media_items(bucket, etag);

	CREATE TABLE IF NOT EXISTS watch_progress (
		media_id TEXT NOT NULL REFERENCES media_items(id) ON DELETE CASCADE,
		viewer_id TEXT NOT NULL DEFAULT 'default',
		position DOUBLE PRECISION NOT NULL DEFAULT 0,
		duration DOUBLE PRECISION NOT NULL DEFAULT 0,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		PRIMARY KEY (media_id, viewer_id)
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
		derived_bytes BIGINT NOT NULL DEFAULT 0,
		encode_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
		error TEXT NOT NULL DEFAULT '',
		worker_id TEXT NOT NULL DEFAULT '',
		attempt INTEGER NOT NULL DEFAULT 0,
		max_attempts INTEGER NOT NULL DEFAULT 3,
		priority INTEGER NOT NULL DEFAULT 0,
		cred_cipher TEXT NOT NULL DEFAULT '',
		active_key TEXT,
		lease_until TIMESTAMPTZ,
		next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
	CREATE UNIQUE INDEX IF NOT EXISTS uq_gw_jobs_active_key
		ON transcode_jobs(active_key) WHERE active_key IS NOT NULL;
	CREATE INDEX IF NOT EXISTS idx_gw_jobs_claim
		ON transcode_jobs(status, next_run_at, priority DESC, created_at ASC);
	CREATE INDEX IF NOT EXISTS idx_gw_jobs_lease
		ON transcode_jobs(status, lease_until) WHERE status = 'running';
	`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init postgres schema: %w", err)
	}

	return &PGStore{db: db}, nil
}

func (p *PGStore) Backend() string                 { return "postgres" }
func (p *PGStore) Ping(ctx context.Context) error  { return p.db.PingContext(ctx) }
func (p *PGStore) Close() error                    { return p.db.Close() }

func (p *PGStore) Upsert(m *MediaRecord) error {
	now := time.Now().UTC()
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

	_, err := p.db.Exec(`
		INSERT INTO media_items (
			id, bucket, object_key, etag, size_bytes, content_type, last_modified,
			duration, width, height, video_codec, audio_codec, pix_fmt, bitrate,
			can_direct_play, subtitles_json, has_thumb,
			cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, streams_json, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)
		ON CONFLICT(id) DO UPDATE SET
			etag = EXCLUDED.etag,
			size_bytes = EXCLUDED.size_bytes,
			content_type = CASE WHEN EXCLUDED.content_type != '' THEN EXCLUDED.content_type ELSE media_items.content_type END,
			last_modified = EXCLUDED.last_modified,
			duration = EXCLUDED.duration,
			width = EXCLUDED.width,
			height = EXCLUDED.height,
			video_codec = EXCLUDED.video_codec,
			audio_codec = EXCLUDED.audio_codec,
			pix_fmt = EXCLUDED.pix_fmt,
			bitrate = EXCLUDED.bitrate,
			can_direct_play = EXCLUDED.can_direct_play,
			subtitles_json = EXCLUDED.subtitles_json,
			has_thumb = CASE WHEN EXCLUDED.has_thumb THEN TRUE ELSE media_items.has_thumb END,
			cmaf_status = CASE WHEN EXCLUDED.etag != media_items.etag THEN EXCLUDED.cmaf_status
			                   WHEN EXCLUDED.cmaf_status != 'none' THEN EXCLUDED.cmaf_status
			                   ELSE media_items.cmaf_status END,
			cmaf_mode = CASE WHEN EXCLUDED.etag != media_items.etag THEN EXCLUDED.cmaf_mode
			                 WHEN EXCLUDED.cmaf_mode != '' THEN EXCLUDED.cmaf_mode
			                 ELSE media_items.cmaf_mode END,
			cmaf_progress = CASE WHEN EXCLUDED.etag != media_items.etag THEN EXCLUDED.cmaf_progress
			                     WHEN EXCLUDED.cmaf_status = 'ready' THEN 100
			                     ELSE media_items.cmaf_progress END,
			derived_bytes = CASE WHEN EXCLUDED.derived_bytes > 0 THEN EXCLUDED.derived_bytes ELSE media_items.derived_bytes END,
			encode_sec = CASE WHEN EXCLUDED.encode_sec > 0 THEN EXCLUDED.encode_sec ELSE media_items.encode_sec END,
			streams_json = CASE WHEN EXCLUDED.etag != media_items.etag THEN EXCLUDED.streams_json
			                    WHEN EXCLUDED.streams_json != '{}' THEN EXCLUDED.streams_json
			                    ELSE media_items.streams_json END,
			updated_at = EXCLUDED.updated_at
	`,
		m.ID, m.Bucket, m.ObjectKey, m.ETag, m.SizeBytes, m.ContentType, m.LastModified.UTC(),
		m.Duration, m.Width, m.Height, m.VideoCodec, m.AudioCodec, m.PixFmt, m.Bitrate,
		m.CanDirectPlay, string(subsBytes), m.HasThumb,
		m.CMAFStatus, m.CMAFMode, m.CMAFProgress, m.CMAFError, m.DerivedBytes, m.EncodeSec, string(streamsBytes), now,
	)
	return err
}

func (p *PGStore) Get(bucket, key string) (*MediaRecord, error) {
	return p.GetByID(MakeMediaID(bucket, key))
}

func (p *PGStore) GetByID(id string) (*MediaRecord, error) {
	row := p.db.QueryRow(`
		SELECT id, bucket, object_key, etag, size_bytes, content_type, last_modified,
		       duration, width, height, video_codec, audio_codec, pix_fmt, bitrate,
		       can_direct_play, subtitles_json, has_thumb,
		       cmaf_status, cmaf_mode, cmaf_progress, cmaf_error, derived_bytes, encode_sec, streams_json, updated_at
		FROM media_items WHERE id = $1
	`, id)
	var m MediaRecord
	var subsJSON, streamsJSON string
	err := row.Scan(
		&m.ID, &m.Bucket, &m.ObjectKey, &m.ETag, &m.SizeBytes, &m.ContentType, &m.LastModified,
		&m.Duration, &m.Width, &m.Height, &m.VideoCodec, &m.AudioCodec, &m.PixFmt, &m.Bitrate,
		&m.CanDirectPlay, &subsJSON, &m.HasThumb,
		&m.CMAFStatus, &m.CMAFMode, &m.CMAFProgress, &m.CMAFError, &m.DerivedBytes, &m.EncodeSec, &streamsJSON, &m.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(subsJSON), &m.Subtitles); err != nil || m.Subtitles == nil {
		m.Subtitles = []probe.SubtitleTrack{}
	}
	if err := json.Unmarshal([]byte(streamsJSON), &m.Streams); err != nil || m.Streams == nil {
		m.Streams = map[string]StreamState{}
	}
	return &m, nil
}

func (p *PGStore) SetHasThumb(bucket, etag string, has bool) error {
	_, err := p.db.Exec(`UPDATE media_items SET has_thumb = $1, updated_at = NOW() WHERE bucket = $2 AND etag = $3`, has, bucket, etag)
	return err
}

// UpdateStreamState uses row-level FOR UPDATE locking so concurrent workers encoding
// different codecs (e.g. h264 + h265) for the same video never overwrite each other's state.
func (p *PGStore) UpdateStreamState(bucket, etag string, st StreamState) (map[string]StreamState, error) {
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	tx, err := p.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var raw string
	err = tx.QueryRow(`SELECT streams_json FROM media_items WHERE bucket = $1 AND etag = $2 LIMIT 1 FOR UPDATE`, bucket, etag).Scan(&raw)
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

	agg := computeStreamAggregate(smap, st.Mode)
	b, _ := json.Marshal(smap)
	if _, err := tx.Exec(`
		UPDATE media_items
		SET streams_json = $1, cmaf_status = $2, cmaf_mode = $3, cmaf_progress = $4, cmaf_error = $5,
		    derived_bytes = $6, encode_sec = $7, updated_at = NOW()
		WHERE bucket = $8 AND etag = $9
	`, string(b), agg.Status, agg.Mode, agg.Progress, agg.Error, agg.DerivedBytes, agg.EncodeSec, bucket, etag); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return smap, nil
}

func (p *PGStore) RemoveStreamState(bucket, etag, mode string) (map[string]StreamState, error) {
	tx, err := p.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var raw string
	err = tx.QueryRow(`SELECT streams_json FROM media_items WHERE bucket = $1 AND etag = $2 LIMIT 1 FOR UPDATE`, bucket, etag).Scan(&raw)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	smap := map[string]StreamState{}
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &smap)
	}
	delete(smap, mode)

	agg := computeStreamAggregate(smap, "")
	b, _ := json.Marshal(smap)
	if _, err := tx.Exec(`
		UPDATE media_items
		SET streams_json = $1, cmaf_status = $2, cmaf_mode = $3, cmaf_progress = $4, cmaf_error = $5,
		    derived_bytes = $6, encode_sec = $7, updated_at = NOW()
		WHERE bucket = $8 AND etag = $9
	`, string(b), agg.Status, agg.Mode, agg.Progress, agg.Error, agg.DerivedBytes, agg.EncodeSec, bucket, etag); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return smap, nil
}

func (p *PGStore) Delete(id string) error {
	_, err := p.db.Exec(`DELETE FROM media_items WHERE id = $1`, id)
	return err
}

func (p *PGStore) CountByETag(bucket, etag string) (int, error) {
	var n int
	err := p.db.QueryRow(`SELECT COUNT(1) FROM media_items WHERE bucket = $1 AND etag = $2`, bucket, etag).Scan(&n)
	return n, err
}

func (p *PGStore) SaveProgress(mediaID, viewerID string, position, duration float64) error {
	if viewerID == "" {
		viewerID = "default"
	}
	_, err := p.db.Exec(`
		INSERT INTO watch_progress (media_id, viewer_id, position, duration, updated_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT(media_id, viewer_id) DO UPDATE SET
			position = EXCLUDED.position,
			duration = CASE WHEN EXCLUDED.duration > 0 THEN EXCLUDED.duration ELSE watch_progress.duration END,
			updated_at = NOW()
	`, mediaID, viewerID, position, duration)
	return err
}

func (p *PGStore) GetProgress(mediaID, viewerID string) (*ProgressRecord, error) {
	if viewerID == "" {
		viewerID = "default"
	}
	var rec ProgressRecord
	err := p.db.QueryRow(`SELECT media_id, viewer_id, position, duration, updated_at FROM watch_progress WHERE media_id = $1 AND viewer_id = $2`,
		mediaID, viewerID).Scan(&rec.MediaID, &rec.ViewerID, &rec.Position, &rec.Duration, &rec.UpdatedAt)
	if err == sql.ErrNoRows {
		return &ProgressRecord{MediaID: mediaID, ViewerID: viewerID}, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// ---- Distributed Job Queue (PostgreSQL FOR UPDATE SKIP LOCKED) ----

func (p *PGStore) EnqueueJob(ctx context.Context, job *TranscodeJobRecord) (bool, *TranscodeJobRecord, error) {
	if job.ID == "" {
		job.ID = NewJobID()
	}
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}
	resJSON, _ := json.Marshal(job.Resolutions)
	rendJSON, _ := json.Marshal(job.Renditions)
	activeKey := JobActiveKey(job.Bucket, job.ETag, job.Mode)

	_, err := p.db.ExecContext(ctx, `
		INSERT INTO transcode_jobs (
			id, bucket, object_key, etag, mode, resolutions_json, renditions_json,
			status, progress, encoder, max_attempts, priority, cred_cipher, active_key,
			next_run_at, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,'queued',0,$8,$9,$10,$11,$12,NOW(),NOW(),NOW())
	`, job.ID, job.Bucket, job.ObjectKey, job.ETag, job.Mode, string(resJSON), string(rendJSON),
		job.Encoder, job.MaxAttempts, job.Priority, job.CredCipher, activeKey)
	if err != nil {
		if isUniqueViolation(err) {
			existing, gerr := p.getActiveJob(ctx, activeKey)
			if gerr != nil {
				return false, nil, gerr
			}
			return false, existing, nil
		}
		return false, nil, err
	}
	job.Status = "queued"
	job.CreatedAt = time.Now().UTC()
	job.UpdatedAt = job.CreatedAt
	return true, job, nil
}

func (p *PGStore) getActiveJob(ctx context.Context, activeKey string) (*TranscodeJobRecord, error) {
	row := p.db.QueryRowContext(ctx, `
		SELECT id, bucket, object_key, etag, mode, resolutions_json, renditions_json,
		       status, progress, encoder, derived_bytes, encode_sec, error,
		       worker_id, attempt, max_attempts, priority, cred_cipher, lease_until, created_at, updated_at
		FROM transcode_jobs WHERE active_key = $1 LIMIT 1
	`, activeKey)
	return scanPGJob(row)
}

func (p *PGStore) ClaimNextJob(ctx context.Context, workerID string, lease time.Duration) (*TranscodeJobRecord, error) {
	leaseMs := lease.Milliseconds()
	if leaseMs < 5000 {
		leaseMs = 5000
	}
	row := p.db.QueryRowContext(ctx, `
		WITH next_job AS (
			SELECT id FROM transcode_jobs
			WHERE status = 'queued' AND next_run_at <= NOW()
			ORDER BY priority DESC, created_at ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE transcode_jobs j
		SET status = 'running',
		    worker_id = $1,
		    attempt = j.attempt + 1,
		    lease_until = NOW() + ($2 * INTERVAL '1 millisecond'),
		    progress = CASE WHEN j.progress < 1 THEN 1 ELSE j.progress END,
		    error = '',
		    updated_at = NOW()
		FROM next_job
		WHERE j.id = next_job.id
		RETURNING j.id, j.bucket, j.object_key, j.etag, j.mode,
		          j.resolutions_json, j.renditions_json, j.status, j.progress,
		          j.encoder, j.derived_bytes, j.encode_sec, j.error,
		          j.worker_id, j.attempt, j.max_attempts, j.priority,
		          j.cred_cipher, j.lease_until, j.created_at, j.updated_at
	`, workerID, leaseMs)
	job, err := scanPGJob(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return job, err
}

func (p *PGStore) HeartbeatJob(ctx context.Context, jobID, workerID string, attempt int, lease time.Duration, progress int, encodeSec float64, encoder string) (bool, error) {
	leaseMs := lease.Milliseconds()
	if leaseMs < 5000 {
		leaseMs = 5000
	}
	res, err := p.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET lease_until = NOW() + ($4 * INTERVAL '1 millisecond'),
		    progress = CASE WHEN $5 > progress THEN $5 ELSE progress END,
		    encode_sec = CASE WHEN $6 > 0 THEN $6 ELSE encode_sec END,
		    encoder = CASE WHEN $7 != '' THEN $7 ELSE encoder END,
		    updated_at = NOW()
		WHERE id = $1 AND worker_id = $2 AND attempt = $3 AND status = 'running'
	`, jobID, workerID, attempt, leaseMs, progress, encodeSec, encoder)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (p *PGStore) CompleteJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, derivedBytes int64, encodeSec float64) (bool, error) {
	res, err := p.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'ready',
		    progress = 100,
		    encoder = CASE WHEN $4 != '' THEN $4 ELSE encoder END,
		    derived_bytes = $5,
		    encode_sec = $6,
		    error = '',
		    active_key = NULL,
		    cred_cipher = '',
		    lease_until = NULL,
		    updated_at = NOW()
		WHERE id = $1 AND worker_id = $2 AND attempt = $3 AND status = 'running'
	`, jobID, workerID, attempt, encoder, derivedBytes, encodeSec)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (p *PGStore) FailJob(ctx context.Context, jobID, workerID string, attempt int, encoder string, encodeSec float64, errMsg string, retryable bool, retryDelay time.Duration) (bool, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	var curAttempt, maxAttempts int
	err = tx.QueryRowContext(ctx, `
		SELECT attempt, max_attempts FROM transcode_jobs
		WHERE id = $1 AND worker_id = $2 AND attempt = $3 AND status = 'running'
		FOR UPDATE
	`, jobID, workerID, attempt).Scan(&curAttempt, &maxAttempts)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if retryable && curAttempt < maxAttempts {
		delayMs := retryDelay.Milliseconds()
		if delayMs < 1000 {
			delayMs = 1000
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE transcode_jobs
			SET status = 'queued',
			    worker_id = '',
			    lease_until = NULL,
			    progress = 0,
			    encoder = CASE WHEN $2 != '' THEN $2 ELSE encoder END,
			    encode_sec = $3,
			    error = $4,
			    next_run_at = NOW() + ($5 * INTERVAL '1 millisecond'),
			    updated_at = NOW()
			WHERE id = $1 AND worker_id = $6 AND attempt = $7 AND status = 'running'
		`, jobID, encoder, encodeSec, errMsg, delayMs, workerID, attempt); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'failed',
		    encoder = CASE WHEN $2 != '' THEN $2 ELSE encoder END,
		    encode_sec = $3,
		    error = $4,
		    active_key = NULL,
		    cred_cipher = '',
		    lease_until = NULL,
		    updated_at = NOW()
		WHERE id = $1 AND worker_id = $5 AND attempt = $6 AND status = 'running'
	`, jobID, encoder, encodeSec, errMsg, workerID, attempt); err != nil {
		return false, err
	}
	return false, tx.Commit()
}

func (p *PGStore) ReclaimExpiredJobs(ctx context.Context) (int, int, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, bucket, etag, mode, resolutions_json, renditions_json, encoder, attempt, max_attempts
		FROM transcode_jobs
		WHERE status = 'running' AND (lease_until IS NULL OR lease_until < NOW())
		FOR UPDATE SKIP LOCKED
	`)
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
		if s.attempt < s.maxAttempts {
			if _, err := tx.ExecContext(ctx, `
				UPDATE transcode_jobs
				SET status = 'queued',
				    worker_id = '',
				    lease_until = NULL,
				    progress = 0,
				    error = 'worker lease expired; requeued for failover',
				    next_run_at = NOW() + INTERVAL '3 seconds',
				    updated_at = NOW()
				WHERE id = $1
			`, s.id); err != nil {
				return requeued, failed, err
			}
			requeued++
		} else {
			if _, err := tx.ExecContext(ctx, `
				UPDATE transcode_jobs
				SET status = 'failed',
				    active_key = NULL,
				    cred_cipher = '',
				    lease_until = NULL,
				    error = 'worker lease expired after max attempts',
				    updated_at = NOW()
				WHERE id = $1
			`, s.id); err != nil {
				return requeued, failed, err
			}
			failed++
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}

	// Sync media_items aggregate status outside the reclaim tx
	for _, s := range items {
		var res []string
		var rends []Rendition
		_ = json.Unmarshal([]byte(s.resJSON), &res)
		_ = json.Unmarshal([]byte(s.rendJSON), &rends)
		if s.attempt < s.maxAttempts {
			_, _ = p.UpdateStreamState(s.bucket, s.etag, StreamState{
				Mode:        s.mode,
				Status:      "queued",
				Progress:    0,
				Encoder:     s.encoder,
				Resolutions: res,
				Renditions:  rends,
				Error:       "worker lease expired; requeued for failover",
			})
		} else {
			_, _ = p.UpdateStreamState(s.bucket, s.etag, StreamState{
				Mode:        s.mode,
				Status:      "failed",
				Encoder:     s.encoder,
				Resolutions: res,
				Renditions:  rends,
				Error:       "worker lease expired after max attempts",
			})
		}
	}
	return requeued, failed, nil
}

func (p *PGStore) CancelActiveJobs(ctx context.Context, bucket, etag, mode string) error {
	if mode == "" || mode == "all" {
		_, err := p.db.ExecContext(ctx, `
			UPDATE transcode_jobs
			SET status = 'failed', active_key = NULL, cred_cipher = '', lease_until = NULL,
			    error = 'cancelled by DELETE /api/derived', updated_at = NOW()
			WHERE bucket = $1 AND etag = $2 AND active_key IS NOT NULL
		`, bucket, etag)
		return err
	}
	_, err := p.db.ExecContext(ctx, `
		UPDATE transcode_jobs
		SET status = 'failed', active_key = NULL, cred_cipher = '', lease_until = NULL,
		    error = 'cancelled by DELETE /api/derived', updated_at = NOW()
		WHERE active_key = $1
	`, JobActiveKey(bucket, etag, mode))
	return err
}

func (p *PGStore) CountActiveJobsByBucket(ctx context.Context, bucket string) (int, error) {
	var n int
	err := p.db.QueryRowContext(ctx, `
		SELECT COUNT(1) FROM transcode_jobs
		WHERE bucket = $1 AND status IN ('queued', 'running')
	`, bucket).Scan(&n)
	return n, err
}

func (p *PGStore) QueueStats(ctx context.Context) (JobQueueStats, error) {
	var st JobQueueStats
	err := p.db.QueryRowContext(ctx, `
		SELECT
			COALESCE(COUNT(*) FILTER (WHERE status = 'queued'), 0),
			COALESCE(COUNT(*) FILTER (WHERE status = 'running'), 0),
			COALESCE(COUNT(DISTINCT worker_id) FILTER (WHERE status = 'running' AND worker_id != ''), 0)
		FROM transcode_jobs
	`).Scan(&st.Queued, &st.Running, &st.ActiveWorkers)
	return st, err
}

func scanPGJob(row *sql.Row) (*TranscodeJobRecord, error) {
	var j TranscodeJobRecord
	var resJSON, rendJSON string
	var lease sql.NullTime
	err := row.Scan(
		&j.ID, &j.Bucket, &j.ObjectKey, &j.ETag, &j.Mode, &resJSON, &rendJSON,
		&j.Status, &j.Progress, &j.Encoder, &j.DerivedBytes, &j.EncodeSec, &j.Error,
		&j.WorkerID, &j.Attempt, &j.MaxAttempts, &j.Priority, &j.CredCipher, &lease, &j.CreatedAt, &j.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	if lease.Valid {
		t := lease.Time
		j.LeaseUntil = &t
	}
	_ = json.Unmarshal([]byte(resJSON), &j.Resolutions)
	_ = json.Unmarshal([]byte(rendJSON), &j.Renditions)
	return &j, nil
}
