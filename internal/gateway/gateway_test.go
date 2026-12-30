package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"s3-stream-gateway/internal/probe"
)

func TestTokenCodecRoundTripAndTamper(t *testing.T) {
	key := sha256.Sum256([]byte("unit-test-secret-key"))
	codec, err := NewTokenCodec(key)
	if err != nil {
		t.Fatalf("NewTokenCodec: %v", err)
	}

	in := PlayTokenPayload{
		AK:     "AKIATEST123",
		SK:     "SECRETTEST456",
		Bucket: "biz-bucket-a",
		ETag:   "deadbeef1234",
		Exp:    time.Now().Add(time.Hour).Unix(),
	}
	tok, err := codec.Seal(in)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	got, err := codec.Open(tok)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got.AK != in.AK || got.SK != in.SK || got.Bucket != in.Bucket || got.ETag != in.ETag {
		t.Fatalf("payload mismatch: got %+v want %+v", got, in)
	}

	tampered := tok[:len(tok)-1] + "A"
	if tampered == tok {
		tampered = tok[:len(tok)-1] + "B"
	}
	if _, err := codec.Open(tampered); err != ErrInvalidToken {
		t.Fatalf("expected ErrInvalidToken for tampered token, got %v", err)
	}

	expTok, err := codec.Seal(PlayTokenPayload{
		AK:     in.AK,
		SK:     in.SK,
		Bucket: in.Bucket,
		ETag:   in.ETag,
		Exp:    time.Now().Add(-5 * time.Second).Unix(),
	})
	if err != nil {
		t.Fatalf("Seal expired: %v", err)
	}
	if _, err := codec.Open(expTok); err != ErrExpiredToken {
		t.Fatalf("expected ErrExpiredToken, got %v", err)
	}
}

func TestDBMultiBucketAndMultiStream(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "gw.db")
	db, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer db.Close()

	now := time.Now().UTC()
	rA := &MediaRecord{
		ID:           MakeMediaID("bucket-a", "demo.mp4"),
		Bucket:       "bucket-a",
		ObjectKey:    "demo.mp4",
		ETag:         "etag-same",
		SizeBytes:    1000,
		LastModified: now,
	}
	rB := &MediaRecord{
		ID:           MakeMediaID("bucket-b", "demo.mp4"),
		Bucket:       "bucket-b",
		ObjectKey:    "demo.mp4",
		ETag:         "etag-same",
		SizeBytes:    1000,
		LastModified: now,
	}

	if err := db.Upsert(rA); err != nil {
		t.Fatalf("Upsert bucket-a: %v", err)
	}
	if err := db.Upsert(rB); err != nil {
		t.Fatalf("Upsert bucket-b: %v", err)
	}

	// Update both h264 and h265 independently on bucket-a
	if _, err := db.UpdateStreamState("bucket-a", "etag-same", StreamState{
		Mode: "h264", Status: "ready", Progress: 100, Resolutions: []string{"1080p", "720p"}, DerivedBytes: 2000,
	}); err != nil {
		t.Fatalf("UpdateStreamState h264: %v", err)
	}
	if _, err := db.UpdateStreamState("bucket-a", "etag-same", StreamState{
		Mode: "h265", Status: "ready", Progress: 100, Resolutions: []string{"1080p", "360p"}, DerivedBytes: 1300,
	}); err != nil {
		t.Fatalf("UpdateStreamState h265: %v", err)
	}

	gotA, err := db.Get("bucket-a", "demo.mp4")
	if err != nil {
		t.Fatalf("Get bucket-a: %v", err)
	}
	if gotA.DerivedBytes != 3300 || len(gotA.Streams) != 2 {
		t.Fatalf("expected combined derived bytes 3300 & 2 streams, got %d / %d", gotA.DerivedBytes, len(gotA.Streams))
	}

	// Selectively remove h265 only
	if _, err := db.RemoveStreamState("bucket-a", "etag-same", "h265"); err != nil {
		t.Fatalf("RemoveStreamState: %v", err)
	}
	gotA, _ = db.Get("bucket-a", "demo.mp4")
	if gotA.DerivedBytes != 2000 || len(gotA.Streams) != 1 || gotA.CMAFStatus != "ready" {
		t.Fatalf("expected only h264 remaining, got status=%s bytes=%d streams=%+v", gotA.CMAFStatus, gotA.DerivedBytes, gotA.Streams)
	}

	if err := db.Delete(rA.ID); err != nil {
		t.Fatalf("Delete bucket-a: %v", err)
	}
	if n, _ := db.CountByETag("bucket-a", "etag-same"); n != 0 {
		t.Fatalf("expected bucket-a count=0, got %d", n)
	}
	if n, _ := db.CountByETag("bucket-b", "etag-same"); n != 1 {
		t.Fatalf("expected bucket-b count=1, got %d", n)
	}
}

func TestBuildCustomLadderResolutionsAndH265(t *testing.T) {
	// 1. 4K source requesting all 4 options -> 4 distinct renditions (H.265 saves ~35% vs H.264)
	src4K := &MediaRecord{Height: 2160, Bitrate: 12_000_000, AudioCodec: "aac", VideoCodec: "h264"}
	r264, l264, err := BuildCustomLadder(src4K, "h264", []string{"360p", "原画", "1080p", "720p"})
	if err != nil {
		t.Fatalf("4K h264: %v", err)
	}
	if !slices.Equal(l264, []string{"original", "1080p", "720p", "360p"}) {
		t.Fatalf("unexpected 4K labels: %v", l264)
	}
	r265, l265, err := BuildCustomLadder(src4K, "h265", []string{"original", "1080p", "720p", "360p"})
	if err != nil {
		t.Fatalf("4K h265: %v", err)
	}
	if !slices.Equal(l265, l264) || r265[1].BitrateK >= r264[1].BitrateK {
		t.Fatalf("expected H.265 bitrate < H.264: h265=%+v h264=%+v", r265, r264)
	}

	// 2. 1080p source picking ["original", "1080p", "360p"] -> deduplicates 1080p!
	src1080 := &MediaRecord{Height: 1080, Bitrate: 5_000_000, AudioCodec: "aac"}
	_, l1080, err := BuildCustomLadder(src1080, "h264", []string{"original", "1080p", "360p"})
	if err != nil {
		t.Fatalf("1080p dedupe: %v", err)
	}
	if len(l1080) != 2 || l1080[1] != "360p" {
		t.Fatalf("expected 2 deduplicated renditions [original, 360p], got %v", l1080)
	}

	// 3. 512p source picking ["1080p", "720p", "360p"] -> skips 1080p & 720p (no upscale!), keeps only 360p
	src512 := &MediaRecord{Height: 512, Bitrate: 1_500_000, AudioCodec: "aac"}
	r512, l512, err := BuildCustomLadder(src512, "h265", []string{"1080p", "720p", "360p"})
	if err != nil {
		t.Fatalf("512p clamp: %v", err)
	}
	if !slices.Equal(l512, []string{"360p"}) || r512[0].Height != 360 {
		t.Fatalf("expected only 360p, got %v %+v", l512, r512)
	}

	// 4. 512p source picking only ["1080p"] -> safely falls back to original (512p) instead of failing
	rFb, lFb, err := BuildCustomLadder(src512, "h264", []string{"1080p"})
	if err != nil {
		t.Fatalf("512p fallback: %v", err)
	}
	if !slices.Equal(lFb, []string{"original"}) || rFb[0].Height != 512 {
		t.Fatalf("expected fallback [original] 512p, got %v %+v", lFb, rFb)
	}

	// 5. remux rejects non-original resolutions
	if _, _, err := BuildCustomLadder(src1080, "remux", []string{"720p"}); err == nil {
		t.Fatalf("expected error when passing 720p to remux mode")
	}

	// 6. invalid resolution rejected
	if _, _, err := BuildCustomLadder(src1080, "h264", []string{"480p"}); err == nil {
		t.Fatalf("expected error for unsupported resolution 480p")
	}
}

func TestScrubPresignedURLs(t *testing.T) {
	raw := `ffmpeg failed on http://10.19.1.93:8333/b/a.mp4?X-Amz-Credential=AKIA123&X-Amz-Signature=secret999 exit 1`
	got := scrubPresignedURLs(raw)
	if got == raw || got != `ffmpeg failed on http://10.19.1.93:8333/b/a.mp4?<redacted> exit 1` {
		t.Fatalf("unexpected scrubbed output: %q", got)
	}
}

func TestDocsAndShakaAssets(t *testing.T) {
	srv := NewServer(&Config{}, nil, nil, nil, nil)
	h := srv.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/docs", nil))
	html := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(html, "/docs/shaka-player.compiled.js") {
		t.Fatalf("GET /docs unexpected status=%d len=%d", rec.Code, rec.Body.Len())
	}
	if xua := rec.Header().Get("X-UA-Compatible"); xua != "IE=edge,chrome=1" {
		t.Fatalf("GET /docs expected X-UA-Compatible=IE=edge,chrome=1, got %q", xua)
	}
	for _, needle := range []string{
		`<meta name="renderer" content="webkit" />`,
		`<meta name="force-rendering" content="webkit" />`,
		`disablePictureInPicture`,
		`controlsList="nodownload"`,
		`id="compat-banner"`,
		`id="browser-matrix"`,
	} {
		if !strings.Contains(html, needle) {
			t.Fatalf("GET /docs missing expected browser-compat fragment %q", needle)
		}
	}

	recJS := httptest.NewRecorder()
	h.ServeHTTP(recJS, httptest.NewRequest(http.MethodGet, "/docs/shaka-player.compiled.js", nil))
	if recJS.Code != http.StatusOK || recJS.Body.Len() < 100_000 {
		t.Fatalf("GET /docs/shaka-player.compiled.js unexpected status=%d len=%d", recJS.Code, recJS.Body.Len())
	}
	if ct := recJS.Header().Get("Content-Type"); !strings.Contains(ct, "javascript") {
		t.Fatalf("unexpected Content-Type for shaka js: %q", ct)
	}
}

func TestDecidePlayMode(t *testing.T) {
	rec := &MediaRecord{
		CanDirectPlay: true,
		Streams: map[string]StreamState{
			"h264": {Mode: "h264", Status: "ready"},
			"h265": {Mode: "h265", Status: "running"},
		},
	}
	ready := map[string]bool{"h264": true}

	// Explicit h264 -> ready cmaf
	if m, c := decidePlayMode(rec, "h264", ready); m != "cmaf" || c != "h264" {
		t.Fatalf("explicit h264: got (%s,%s) want (cmaf,h264)", m, c)
	}
	// Explicit h265 while running -> transcoding (must not silently fall back to h264/direct)
	if m, c := decidePlayMode(rec, "h265", ready); m != "transcoding" || c != "" {
		t.Fatalf("explicit running h265: got (%s,%s) want (transcoding,'')", m, c)
	}
	// Explicit remux when not transcoded -> needs_transcode
	if m, c := decidePlayMode(rec, "remux", ready); m != "needs_transcode" || c != "" {
		t.Fatalf("explicit missing remux: got (%s,%s) want (needs_transcode,'')", m, c)
	}
	// Omitted codec with ready h264 -> cmaf h264
	if m, c := decidePlayMode(rec, "", ready); m != "cmaf" || c != "h264" {
		t.Fatalf("auto with ready h264: got (%s,%s) want (cmaf,h264)", m, c)
	}
	// Omitted codec with no ready streams & playable MP4 -> direct
	if m, c := decidePlayMode(&MediaRecord{CanDirectPlay: true}, "", map[string]bool{}); m != "direct" || c != "" {
		t.Fatalf("auto no streams playable: got (%s,%s) want (direct,'')", m, c)
	}
}

func TestJobCredDomainSeparation(t *testing.T) {
	key := sha256.Sum256([]byte("ha-shared-secret-key"))
	codec, err := NewTokenCodec(key)
	if err != nil {
		t.Fatalf("NewTokenCodec: %v", err)
	}

	jc, err := codec.SealJobCred(JobCredPayload{
		AK: "AK_WORKER", SK: "SK_WORKER", Bucket: "b1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("SealJobCred: %v", err)
	}
	got, err := codec.OpenJobCred(jc)
	if err != nil || got.AK != "AK_WORKER" || got.SK != "SK_WORKER" || got.Bucket != "b1" {
		t.Fatalf("OpenJobCred mismatch: got=%+v err=%v", got, err)
	}

	// Domain separation: job cred cannot open as play token, and play token cannot open as job cred
	if _, err := codec.Open(jc); err != ErrInvalidToken {
		t.Fatalf("expected ErrInvalidToken opening job cred as play token, got %v", err)
	}
	pt, _ := codec.Seal(PlayTokenPayload{
		AK: "AK_PLAY", SK: "SK_PLAY", Bucket: "b1", ETag: "e1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if _, err := codec.OpenJobCred(pt); err != ErrInvalidToken {
		t.Fatalf("expected ErrInvalidToken opening play token as job cred, got %v", err)
	}
}

func TestConfigRedactedDSNAndRoleValidation(t *testing.T) {
	cfg := &Config{DatabaseURL: "postgres://vod:supersecret@10.19.1.91:5432/vod?sslmode=disable"}
	redacted := cfg.RedactedDatabaseURL()
	if strings.Contains(redacted, "supersecret") || !strings.Contains(redacted, "10.19.1.91:5432/vod") {
		t.Fatalf("unexpected redacted DSN: %q", redacted)
	}

	t.Setenv("DATABASE_URL", "")
	t.Setenv("PG_DSN", "")
	t.Setenv("PLAY_TOKEN_SECRET", "")
	t.Setenv("PLAY_TOKEN_SECRETS", "")
	t.Setenv("S3_ENDPOINTS", "")
	if _, err := LoadConfig("api"); err == nil {
		t.Fatalf("expected error when role=api without S3_ENDPOINTS/DATABASE_URL")
	}
	t.Setenv("S3_ENDPOINTS", "http://127.0.0.1:8333")
	if _, err := LoadConfig("api"); err == nil {
		t.Fatalf("expected error when role=api without DATABASE_URL")
	}
	t.Setenv("DATABASE_URL", "postgres://u:p@127.0.0.1:5432/db")
	if _, err := LoadConfig("worker"); err == nil {
		t.Fatalf("expected error when role=worker without explicit PLAY_TOKEN_SECRET")
	}
}

func TestSQLiteJobQueueLifecycleAndFailover(t *testing.T) {
	db, err := OpenDB(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer db.Close()

	runStoreQueueContract(t, db, "sqlite-test-bucket")
}

func TestPGStoreDistributedQueueAndFailover(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("TEST_PG_DSN"))
	if dsn == "" {
		t.Skip("set TEST_PG_DSN to run live PostgreSQL HA queue tests")
	}
	pg, err := OpenPGStore(dsn)
	if err != nil {
		t.Fatalf("OpenPGStore: %v", err)
	}
	defer pg.Close()

	testBucket := "ut-pg-" + NewJobID()
	t.Cleanup(func() {
		_, _ = pg.db.Exec(`DELETE FROM transcode_jobs WHERE bucket = $1`, testBucket)
		_, _ = pg.db.Exec(`DELETE FROM media_items WHERE bucket = $1`, testBucket)
	})

	runStoreQueueContract(t, pg, testBucket)

	// Concurrency test: 6 parallel workers racing via FOR UPDATE SKIP LOCKED for 3 jobs -> each job claimed exactly once
	for i := 0; i < 3; i++ {
		_, _, err := pg.EnqueueJob(context.Background(), &TranscodeJobRecord{
			Bucket: testBucket, ObjectKey: "race_" + string(rune('a'+i)) + ".mp4", ETag: "etag_race_" + string(rune('a'+i)),
			Mode: "h264", Resolutions: []string{"720p"}, MaxAttempts: 2, CredCipher: "enc-race",
		})
		if err != nil {
			t.Fatalf("Enqueue race job %d: %v", i, err)
		}
	}
	var mu sync.Mutex
	claimed := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			wid := "race-worker-" + string(rune('0'+idx))
			for {
				j, err := pg.ClaimNextJob(context.Background(), wid, 30*time.Second)
				if err != nil || j == nil {
					return
				}
				if j.Bucket != testBucket {
					continue
				}
				mu.Lock()
				claimed[j.ID]++
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if len(claimed) != 3 {
		t.Fatalf("expected 3 unique race jobs claimed, got %d (%+v)", len(claimed), claimed)
	}
	for id, cnt := range claimed {
		if cnt != 1 {
			t.Fatalf("job %s claimed %d times (double-claim bug!)", id, cnt)
		}
	}
}

func runStoreQueueContract(t *testing.T, st Store, bucket string) {
	t.Helper()
	ctx := context.Background()

	// Seed media_items row
	rec := &MediaRecord{
		ID: MakeMediaID(bucket, "clip.mp4"), Bucket: bucket, ObjectKey: "clip.mp4",
		ETag: "etag-q1", SizeBytes: 1024, LastModified: time.Now().UTC(),
	}
	if err := st.Upsert(rec); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// 1. Enqueue & deduplication on active_key
	enq1, j1, err := st.EnqueueJob(ctx, &TranscodeJobRecord{
		Bucket: bucket, ObjectKey: "clip.mp4", ETag: "etag-q1", Mode: "h265",
		Resolutions: []string{"original", "360p"}, MaxAttempts: 2, CredCipher: "cipher-secret-1",
	})
	if err != nil || !enq1 || j1 == nil {
		t.Fatalf("first EnqueueJob failed: enq=%v err=%v", enq1, err)
	}
	enq2, j2, err := st.EnqueueJob(ctx, &TranscodeJobRecord{
		Bucket: bucket, ObjectKey: "clip.mp4", ETag: "etag-q1", Mode: "h265",
		Resolutions: []string{"original", "360p"}, MaxAttempts: 2, CredCipher: "cipher-secret-dup",
	})
	if err != nil || enq2 || j2 == nil || j2.ID != j1.ID {
		t.Fatalf("duplicate EnqueueJob should dedupe to %s: enq=%v got=%+v err=%v", j1.ID, enq2, j2, err)
	}

	// 2. Claim by worker-A & verify heartbeat fencing (by worker_id AND attempt)
	claimed, err := st.ClaimNextJob(ctx, "worker-A", 10*time.Second)
	if err != nil || claimed == nil || claimed.ID != j1.ID || claimed.Attempt != 1 {
		t.Fatalf("ClaimNextJob mismatch: got=%+v err=%v", claimed, err)
	}
	if owned, err := st.HeartbeatJob(ctx, j1.ID, "worker-A", claimed.Attempt, 10*time.Second, 35, 12.5, "libx265"); err != nil || !owned {
		t.Fatalf("HeartbeatJob by owner failed: owned=%v err=%v", owned, err)
	}
	if owned, err := st.HeartbeatJob(ctx, j1.ID, "worker-B", claimed.Attempt, 10*time.Second, 50, 15.0, "libx265"); err != nil || owned {
		t.Fatalf("HeartbeatJob by non-owner should fail fencing: owned=%v err=%v", owned, err)
	}
	if owned, err := st.HeartbeatJob(ctx, j1.ID, "worker-A", claimed.Attempt+1, 10*time.Second, 50, 15.0, "libx265"); err != nil || owned {
		t.Fatalf("HeartbeatJob with wrong attempt should fail fencing: owned=%v err=%v", owned, err)
	}

	// 3. Simulate transient failure -> retry requeue -> worker-B claims attempt 2 -> complete & wipe cred
	requeued, err := st.FailJob(ctx, j1.ID, "worker-A", claimed.Attempt, "libx265", 13.0, "transient network", true, 5*time.Millisecond)
	if err != nil || !requeued {
		t.Fatalf("FailJob retryable should requeue: requeued=%v err=%v", requeued, err)
	}
	time.Sleep(1100 * time.Millisecond)

	claimed2, err := st.ClaimNextJob(ctx, "worker-B", 10*time.Second)
	if err != nil || claimed2 == nil || claimed2.ID != j1.ID || claimed2.Attempt != 2 || claimed2.CredCipher != "cipher-secret-1" {
		t.Fatalf("second ClaimNextJob mismatch: got=%+v err=%v", claimed2, err)
	}
	completed, err := st.CompleteJob(ctx, j1.ID, "worker-B", claimed2.Attempt, "libx265", 99999, 22.4)
	if err != nil || !completed {
		t.Fatalf("CompleteJob by owner failed: completed=%v err=%v", completed, err)
	}
	// M7 guard: duplicate or non-owner CompleteJob must report completed=false
	completedAgain, err := st.CompleteJob(ctx, j1.ID, "worker-A", claimed.Attempt, "libx265", 99999, 22.4)
	if err != nil || completedAgain {
		t.Fatalf("CompleteJob by non-owner / already-finished must return false: completed=%v err=%v", completedAgain, err)
	}

	// 4. After completion, active_key is released -> re-enqueueing same (bucket,etag,mode) succeeds cleanly
	enq3, j3, err := st.EnqueueJob(ctx, &TranscodeJobRecord{
		Bucket: bucket, ObjectKey: "clip.mp4", ETag: "etag-q1", Mode: "h265",
		Resolutions: []string{"720p"}, MaxAttempts: 1, CredCipher: "cipher-secret-2",
	})
	if err != nil || !enq3 || j3.ID == j1.ID {
		t.Fatalf("re-enqueue after completion failed: enq=%v j3=%+v err=%v", enq3, j3, err)
	}

	// 5. CancelActiveJobs cancels the new queued job cleanly
	if err := st.CancelActiveJobs(ctx, bucket, "etag-q1", "h265"); err != nil {
		t.Fatalf("CancelActiveJobs: %v", err)
	}
	if none, err := st.ClaimNextJob(ctx, "worker-C", 10*time.Second); err != nil || (none != nil && none.Bucket == bucket) {
		t.Fatalf("expected no active job after cancel, got %+v err=%v", none, err)
	}
}

func TestConfigSecretStrengthAndDecoupledTimeouts(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@127.0.0.1:5432/db")
	t.Setenv("PLAY_TOKEN_SECRET", "too-short-secret")
	if _, err := LoadConfig("api"); err == nil {
		t.Fatalf("expected error for short PLAY_TOKEN_SECRET (<32 chars)")
	}
	if _, err := LoadConfig("all"); err == nil {
		t.Fatalf("expected error for short explicit PLAY_TOKEN_SECRET in role=all")
	}

	strong := strings.Repeat("a", 64)
	t.Setenv("PLAY_TOKEN_SECRET", strong)
	t.Setenv("DATABASE_URL", "")
	t.Setenv("DATA_DIR", t.TempDir())
	cfg, err := LoadConfig("all")
	if err != nil {
		t.Fatalf("LoadConfig with strong secret: %v", err)
	}
	if cfg.JobExecTimeout != 4*time.Hour || cfg.DrainTimeout != 30*time.Minute {
		t.Fatalf("expected decoupled timeouts exec=4h drain=30m, got exec=%s drain=%s", cfg.JobExecTimeout, cfg.DrainTimeout)
	}
}

func TestTokenLengthLimitAndVersionPrefix(t *testing.T) {
	key := deriveMasterKey(strings.Repeat("k", 48))
	codec, err := NewTokenCodec(key)
	if err != nil {
		t.Fatalf("NewTokenCodec: %v", err)
	}
	tok, err := codec.Seal(PlayTokenPayload{
		AK: "AK1", SK: "SK1", Bucket: "b1", ETag: "e1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !strings.HasPrefix(tok, "v2.") {
		t.Fatalf("expected v2. prefix on token, got %q", tok)
	}
	oversized := "v2." + strings.Repeat("A", maxTokenEncodedLen+100)
	if _, err := codec.Open(oversized); err != ErrInvalidToken {
		t.Fatalf("expected ErrInvalidToken for oversized token, got %v", err)
	}

	// Rolling-upgrade compat: v3.1 node with v1 signing emits v1 tokens readable by v3.0 & v3.1,
	// while v3.1 node with v2 signing reads BOTH v1 (in-flight v3.0) and v2 tokens (and maintains domain separation).
	secret := strings.Repeat("s", 64)
	v2Key := deriveMasterKey(secret)
	v1Key := sha256.Sum256([]byte(secret))
	phase1Codec, err := NewTokenCodecWithCompat(v2Key, v1Key, "v1")
	if err != nil {
		t.Fatalf("phase1Codec: %v", err)
	}
	phase2Codec, err := NewTokenCodecWithCompat(v2Key, v1Key, "v2")
	if err != nil {
		t.Fatalf("phase2Codec: %v", err)
	}
	v1Tok, err := phase1Codec.Seal(PlayTokenPayload{
		AK: "AK_OLD", SK: "SK_OLD", Bucket: "b1", ETag: "e1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil || strings.HasPrefix(v1Tok, "v2.") {
		t.Fatalf("expected unprefixed v1 token in Phase 1, got %q err=%v", v1Tok, err)
	}
	if p, err := phase2Codec.Open(v1Tok); err != nil || p.AK != "AK_OLD" {
		t.Fatalf("phase2 (v3.1) must still open in-flight v1 play token: p=%+v err=%v", p, err)
	}
	if _, err := phase2Codec.OpenJobCred(v1Tok); err != ErrInvalidToken {
		t.Fatalf("v1 play token must NOT open as job cred, got %v", err)
	}
	v1Cred, err := phase1Codec.SealJobCred(JobCredPayload{
		AK: "AK_W", SK: "SK_W", Bucket: "b1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil || strings.HasPrefix(v1Cred, "v2.") {
		t.Fatalf("expected unprefixed v1 job cred in Phase 1, got %q err=%v", v1Cred, err)
	}
	if c, err := phase2Codec.OpenJobCred(v1Cred); err != nil || c.AK != "AK_W" {
		t.Fatalf("phase2 (v3.1) worker must still open in-flight v1 job cred: c=%+v err=%v", c, err)
	}
	if _, err := phase2Codec.Open(v1Cred); err != ErrInvalidToken {
		t.Fatalf("v1 job cred must NOT open as play token, got %v", err)
	}
}

func TestHTTPDataPlaneSecurityHeadersHEADAndRange(t *testing.T) {
	var headCalls, getCalls atomic.Int32
	stubS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			headCalls.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8") // malicious S3 metadata!
			w.Header().Set("Content-Length", "16")
			w.Header().Set("ETag", `"seg-etag-1"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCalls.Add(1)
			if r.Header.Get("Range") == "bytes=999999-" {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8") // malicious S3 metadata!
			w.Header().Set("ETag", `"seg-etag-1"`)
			if r.Header.Get("Range") == "bytes=0-3" {
				w.Header().Set("Content-Range", "bytes 0-3/16")
				w.Header().Set("Content-Length", "4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("0123"))
				return
			}
			w.Header().Set("Content-Length", "16")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("0123456789abcdef"))
		}
	}))
	defer stubS3.Close()

	cfg := &Config{
		Role:               "all",
		S3Endpoints:        []string{stubS3.URL},
		S3PublicEndpoint:   stubS3.URL,
		S3Region:           "us-east-1",
		S3UsePathStyle:     true,
		DerivedPrefix:      ".stream-media",
		CORSAllowedOrigins: []string{"*"},
	}
	codec, err := NewTokenCodec(deriveMasterKey(strings.Repeat("x", 48)))
	if err != nil {
		t.Fatalf("NewTokenCodec: %v", err)
	}
	tok, err := codec.Seal(PlayTokenPayload{
		AK: "AK", SK: "SK", Bucket: "b1", ETag: "etag1", Exp: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	srv := NewServer(cfg, NewS3Factory(cfg), nil, nil, codec)
	h := srv.Handler()

	// 1. Stored-XSS block: .html under derived prefix MUST return 404 without even calling S3
	recXSS := httptest.NewRecorder()
	h.ServeHTTP(recXSS, httptest.NewRequest(http.MethodGet, "/api/p/"+tok+"/cmaf/evil.html", nil))
	if recXSS.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for .html on data plane, got %d body=%s", recXSS.Code, recXSS.Body.String())
	}
	if getCalls.Load() != 0 || headCalls.Load() != 0 {
		t.Fatalf("expected 0 S3 calls for blocked .html extension, got get=%d head=%d", getCalls.Load(), headCalls.Load())
	}

	// 2. .m4s segment must ignore malicious S3 text/html Content-Type and force video/mp4 + nosniff + strict non-sandbox CSP + 1y immutable
	recSeg := httptest.NewRecorder()
	h.ServeHTTP(recSeg, httptest.NewRequest(http.MethodGet, "/api/p/"+tok+"/cmaf/r_abc123/seg-1.m4s", nil))
	if recSeg.Code != http.StatusOK {
		t.Fatalf("GET .m4s status=%d", recSeg.Code)
	}
	if ct := recSeg.Header().Get("Content-Type"); ct != "video/mp4" {
		t.Fatalf("expected forced video/mp4, got %q", ct)
	}
	if recSeg.Header().Get("X-Content-Type-Options") != "nosniff" || recSeg.Header().Get("Content-Security-Policy") != derivedMediaCSP {
		t.Fatalf("missing security headers: nosniff=%q csp=%q", recSeg.Header().Get("X-Content-Type-Options"), recSeg.Header().Get("Content-Security-Policy"))
	}
	if cc := recSeg.Header().Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
		t.Fatalf("unexpected .m4s Cache-Control: %q", cc)
	}

	// 3. Manifest .mpd gets max-age=300 and forced application/dash+xml
	recMPD := httptest.NewRecorder()
	h.ServeHTTP(recMPD, httptest.NewRequest(http.MethodGet, "/api/p/"+tok+"/cmaf/r_abc123/manifest.mpd", nil))
	if recMPD.Code != http.StatusOK || recMPD.Header().Get("Content-Type") != "application/dash+xml" || recMPD.Header().Get("Cache-Control") != "public, max-age=300" {
		t.Fatalf("unexpected .mpd response: code=%d ct=%q cc=%q", recMPD.Code, recMPD.Header().Get("Content-Type"), recMPD.Header().Get("Cache-Control"))
	}

	// 4. HEAD uses S3 HeadObject (not GetObject)
	beforeGet := getCalls.Load()
	recHead := httptest.NewRecorder()
	h.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/api/p/"+tok+"/cmaf/r_abc123/seg-1.m4s", nil))
	if recHead.Code != http.StatusOK || headCalls.Load() != 1 || getCalls.Load() != beforeGet {
		t.Fatalf("HEAD should call HeadObject only: code=%d headCalls=%d getDelta=%d", recHead.Code, headCalls.Load(), getCalls.Load()-beforeGet)
	}

	// 5. Range 206 and unsatisfiable Range 416
	req206 := httptest.NewRequest(http.MethodGet, "/api/p/"+tok+"/cmaf/r_abc123/seg-1.m4s", nil)
	req206.Header.Set("Range", "bytes=0-3")
	rec206 := httptest.NewRecorder()
	h.ServeHTTP(rec206, req206)
	if rec206.Code != http.StatusPartialContent || rec206.Body.String() != "0123" {
		t.Fatalf("Range 206 failed: code=%d body=%q", rec206.Code, rec206.Body.String())
	}

	req416 := httptest.NewRequest(http.MethodGet, "/api/p/"+tok+"/cmaf/r_abc123/seg-1.m4s", nil)
	req416.Header.Set("Range", "bytes=999999-")
	rec416 := httptest.NewRecorder()
	h.ServeHTTP(rec416, req416)
	if rec416.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("expected 416 for unsatisfiable range, got %d", rec416.Code)
	}
}

func TestHTTPBoundariesHealthBodyLimitCORSAndRecovery(t *testing.T) {
	cfg := &Config{
		Role:                "api",
		NodeID:              "api-test",
		S3Endpoints:         []string{"http://10.19.1.93:8333"},
		S3PublicEndpoint:    "http://10.19.1.93:8333",
		DerivedPrefix:       ".stream-media",
		DocsDisabled:        true,
		HealthExposeDetails: false,
		CORSAllowedOrigins:  []string{"https://trusted.example.com"},
	}
	srv := NewServer(cfg, NewS3Factory(cfg), nil, nil, nil)
	h := srv.Handler()

	// 1. /api/health omits internal s3_endpoint by default
	recH := httptest.NewRecorder()
	h.ServeHTTP(recH, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if recH.Code != http.StatusOK || strings.Contains(recH.Body.String(), "10.19.1.93") {
		t.Fatalf("health leaked internal S3 endpoint or bad status: code=%d body=%s", recH.Code, recH.Body.String())
	}

	// 2. DOCS_ENABLED=false disables /docs
	recD := httptest.NewRecorder()
	h.ServeHTTP(recD, httptest.NewRequest(http.MethodGet, "/docs", nil))
	if recD.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when DocsDisabled=true, got %d", recD.Code)
	}

	// 3. CORS allowlist honors trusted origin and rejects untrusted origin
	reqOK := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	reqOK.Header.Set("Origin", "https://trusted.example.com")
	recOK := httptest.NewRecorder()
	h.ServeHTTP(recOK, reqOK)
	if got := recOK.Header().Get("Access-Control-Allow-Origin"); got != "https://trusted.example.com" {
		t.Fatalf("expected trusted CORS origin echoed, got %q", got)
	}
	reqBad := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	reqBad.Header.Set("Origin", "https://evil.example.com")
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, reqBad)
	if got := recBad.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty CORS header for untrusted origin, got %q", got)
	}

	// 4. Oversized JSON body (>64KB) rejected with 413
	bigBody := `{"bucket":"b1","object_key":"` + strings.Repeat("a", maxJSONBodyBytes+1024) + `"}`
	reqBig := httptest.NewRequest(http.MethodPost, "/api/play", strings.NewReader(bigBody))
	reqBig.Header.Set("X-S3-Access-Key", "AK")
	reqBig.Header.Set("X-S3-Secret-Key", "SK")
	recBig := httptest.NewRecorder()
	h.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for >64KB JSON body, got %d body=%s", recBig.Code, recBig.Body.String())
	}

	// 5. Panic recovery middleware catches panics cleanly
	panicHandler := withRecovery(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))
	recP := httptest.NewRecorder()
	panicHandler.ServeHTTP(recP, httptest.NewRequest(http.MethodGet, "/boom", nil))
	if recP.Code != http.StatusInternalServerError || !strings.Contains(recP.Body.String(), "internal server error") {
		t.Fatalf("expected 500 JSON from recovery middleware, got code=%d body=%s", recP.Code, recP.Body.String())
	}
}

func TestPlayVersionedRevURLsProbeNotCachedAndDeleteETagGuard(t *testing.T) {
	var listCalls atomic.Int32
	stubS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			listCalls.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>b1</Name><IsTruncated>false</IsTruncated></ListBucketResult>`))
			return
		}
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("ETag", `"etag-probe-test"`)
			w.Header().Set("Content-Length", "12")
			w.Header().Set("Content-Type", "video/mp4")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			// Deliberately invalid MP4 bytes so ffprobe fails
			w.Header().Set("Content-Length", "12")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("not-an-mp4!!"))
		}
	}))
	defer stubS3.Close()

	db, err := OpenDB(filepath.Join(t.TempDir(), "http.db"))
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer db.Close()

	cfg := &Config{
		Role:             "all",
		S3Endpoints:      []string{stubS3.URL},
		S3PublicEndpoint: stubS3.URL,
		S3Region:         "us-east-1",
		S3UsePathStyle:   true,
		S3PresignTTL:     time.Hour,
		DerivedPrefix:    ".stream-media",
	}
	codec, _ := NewTokenCodec(deriveMasterKey(strings.Repeat("z", 48)))
	srv := NewServer(cfg, NewS3Factory(cfg), db, nil, codec)
	h := srv.Handler()

	// 1. M8: When ffprobe fails, POST /api/play must NOT permanently cache empty 0x0 metadata in DB
	playReq := httptest.NewRequest(http.MethodPost, "/api/play", bytes.NewBufferString(`{"bucket":"b1","object_key":"broken.mp4"}`))
	playReq.Header.Set("X-S3-Access-Key", "AK")
	playReq.Header.Set("X-S3-Secret-Key", "SK")
	playRec := httptest.NewRecorder()
	h.ServeHTTP(playRec, playReq)
	if playRec.Code != http.StatusOK {
		t.Fatalf("POST /api/play status=%d body=%s", playRec.Code, playRec.Body.String())
	}
	if _, err := db.Get("b1", "broken.mp4"); err == nil {
		t.Fatalf("failed ffprobe must NOT be persisted into media_items cache")
	}

	// 2. H3: Pre-indexed record with versioned Rev produces /cmaf/<rev>/manifest.mpd URLs
	if err := db.Upsert(&MediaRecord{
		ID: MakeMediaID("b1", "ready.mp4"), Bucket: "b1", ObjectKey: "ready.mp4",
		ETag: "etag-probe-test", SizeBytes: 12, LastModified: time.Now().UTC(),
		Width: 1280, Height: 720, VideoCodec: "h264", CanDirectPlay: true,
		CMAFStatus: "ready", CMAFMode: "h264", CMAFProgress: 100,
		Streams: map[string]StreamState{
			"h264": {Mode: "h264", Status: "ready", Progress: 100, Rev: "r_deadbeef1234"},
			"h265": {Mode: "h265", Status: "ready", Progress: 100, Rev: ""}, // legacy unversioned
		},
	}); err != nil {
		t.Fatalf("Upsert ready.mp4: %v", err)
	}
	playReady := httptest.NewRequest(http.MethodPost, "/api/play", bytes.NewBufferString(`{"bucket":"b1","object_key":"ready.mp4","codec":"h264"}`))
	playReady.Header.Set("X-S3-Access-Key", "AK")
	playReady.Header.Set("X-S3-Secret-Key", "SK")
	recReady := httptest.NewRecorder()
	h.ServeHTTP(recReady, playReady)
	var playJSON map[string]any
	if err := json.Unmarshal(recReady.Body.Bytes(), &playJSON); err != nil {
		t.Fatalf("decode play resp: %v", err)
	}
	dashURL, _ := playJSON["dash_url"].(string)
	if !strings.HasSuffix(dashURL, "/cmaf/r_deadbeef1234/manifest.mpd") {
		t.Fatalf("expected versioned dash_url ending with /cmaf/r_deadbeef1234/manifest.mpd, got %q", dashURL)
	}
	streamsMap, _ := playJSON["streams"].(map[string]any)
	h265Map, _ := streamsMap["h265"].(map[string]any)
	if legacyURL, _ := h265Map["dash_url"].(string); !strings.HasSuffix(legacyURL, "/cmaf_h265/manifest.mpd") {
		t.Fatalf("expected legacy unversioned dash_url for empty rev, got %q", legacyURL)
	}

	// 3. M12: DELETE /api/derived with arbitrary unindexed etag must NOT issue S3 ListObjects/Delete
	beforeList := listCalls.Load()
	delReq := httptest.NewRequest(http.MethodDelete, "/api/derived", bytes.NewBufferString(`{"bucket":"b1","etag":"UNINDEXED-ARBITRARY-ETAG"}`))
	delReq.Header.Set("X-S3-Access-Key", "AK")
	delReq.Header.Set("X-S3-Secret-Key", "SK")
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK || listCalls.Load() != beforeList {
		t.Fatalf("unindexed etag delete should skip S3 listing: code=%d listDelta=%d body=%s", delRec.Code, listCalls.Load()-beforeList, delRec.Body.String())
	}
}

func TestSQLiteRestartRequeuesInsteadOfDroppingQueue(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "restart.db")
	db, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB 1: %v", err)
	}
	ctx := context.Background()
	_, j1, err := db.EnqueueJob(ctx, &TranscodeJobRecord{
		Bucket: "b1", ObjectKey: "a.mp4", ETag: "e1", Mode: "h264", MaxAttempts: 3, CredCipher: "c1",
	})
	if err != nil {
		t.Fatalf("enqueue j1: %v", err)
	}
	_, j2, err := db.EnqueueJob(ctx, &TranscodeJobRecord{
		Bucket: "b1", ObjectKey: "b.mp4", ETag: "e2", Mode: "h264", MaxAttempts: 3, CredCipher: "c2",
	})
	if err != nil {
		t.Fatalf("enqueue j2: %v", err)
	}
	// Claim j1 -> running; leave j2 -> queued
	if _, err := db.ClaimNextJob(ctx, "wk-before", 30*time.Second); err != nil {
		t.Fatalf("claim j1: %v", err)
	}
	_ = db.Close()

	// Reopen DB (simulating single-node restart): BOTH j1 and j2 must be claimable!
	db2, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB 2: %v", err)
	}
	defer db2.Close()

	c1, err := db2.ClaimNextJob(ctx, "wk-after", 30*time.Second)
	c2, err2 := db2.ClaimNextJob(ctx, "wk-after", 30*time.Second)
	if c1 == nil || c2 == nil {
		t.Fatalf("expected both jobs recoverable after restart: c1=%+v (%v) c2=%+v (%v)", c1, err, c2, err2)
	}
	gotIDs := []string{c1.ID, c2.ID}
	if !slices.Contains(gotIDs, j1.ID) || !slices.Contains(gotIDs, j2.ID) {
		t.Fatalf("unexpected reclaimed job IDs: got %v want {%s, %s}", gotIDs, j1.ID, j2.ID)
	}

	// M6: running row with lease_until IS NULL must also be reclaimed
	if _, err := db2.db.Exec(`UPDATE transcode_jobs SET lease_until = NULL WHERE id = ?`, c1.ID); err != nil {
		t.Fatalf("nullify lease_until: %v", err)
	}
	reqN, failN, err := db2.ReclaimExpiredJobs(ctx)
	if err != nil || reqN != 1 || failN != 0 {
		t.Fatalf("expected 1 reclaimed NULL-lease job, got req=%d fail=%d err=%v", reqN, failN, err)
	}
}

func TestS3FactoryRuntimeFailoverAndCache(t *testing.T) {
	s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	s2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer s2.Close()

	cfg := &Config{
		S3Endpoints:    []string{s1.URL, s2.URL},
		S3Region:       "us-east-1",
		S3UsePathStyle: true,
	}
	f := NewS3Factory(cfg)
	if f.ActiveEndpoint() != s1.URL {
		t.Fatalf("expected initial active=%s got=%s", s1.URL, f.ActiveEndpoint())
	}

	c1, err := f.ForCreds(context.Background(), "AK", "SK")
	c2, err2 := f.ForCreds(context.Background(), "AK", "SK")
	if err != nil || err2 != nil || c1 != c2 {
		t.Fatalf("expected cached TenantS3 client pointer reuse")
	}

	// Shut down s1 -> after s3FailoverThreshold consecutive transport errors, must fail over to s2
	s1.Close()
	for i := 0; i < s3FailoverThreshold; i++ {
		_ = c1.HeadBucket(context.Background(), "b1")
	}
	if f.ActiveEndpoint() != s2.URL {
		t.Fatalf("expected runtime failover to %s after %d transport errors, still on %s", s2.URL, s3FailoverThreshold, f.ActiveEndpoint())
	}
}

// Regression test for review finding 4.1 (PoC M-1):
// A stale slot on the SAME NodeID must be fenced out by attempt once its lease is reclaimed and re-claimed.
func TestRegression_FencingByAttemptPreventsSameNodeStaleSlot(t *testing.T) {
	db, err := OpenDB(filepath.Join(t.TempDir(), "fence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	job := &TranscodeJobRecord{Bucket: "b", ObjectKey: "k", ETag: "e", Mode: "h264", MaxAttempts: 3, CredCipher: "x"}
	if ok, _, err := db.EnqueueJob(ctx, job); err != nil || !ok {
		t.Fatalf("enqueue ok=%v err=%v", ok, err)
	}
	slotA, err := db.ClaimNextJob(ctx, "node-1", 10*time.Millisecond)
	if err != nil || slotA == nil || slotA.Attempt != 1 {
		t.Fatalf("claim A: %+v err=%v", slotA, err)
	}
	time.Sleep(30 * time.Millisecond)
	if req, _, err := db.ReclaimExpiredJobs(ctx); err != nil || req != 1 {
		t.Fatalf("reclaim req=%d err=%v", req, err)
	}
	time.Sleep(3100 * time.Millisecond)
	slotB, err := db.ClaimNextJob(ctx, "node-1", time.Minute)
	if err != nil || slotB == nil || slotB.Attempt != 2 {
		t.Fatalf("claim B: %+v err=%v", slotB, err)
	}

	// Stale slot A (attempt=1) on the SAME node-1 must be rejected by HeartbeatJob, FailJob, and CompleteJob!
	if owned, err := db.HeartbeatJob(ctx, slotA.ID, "node-1", slotA.Attempt, time.Minute, 50, 1, "libx264"); err != nil || owned {
		t.Fatalf("stale slot A heartbeat must be fenced out: owned=%v err=%v", owned, err)
	}
	if req, err := db.FailJob(ctx, slotA.ID, "node-1", slotA.Attempt, "libx264", 1, "stale fail", true, time.Second); err != nil || req {
		t.Fatalf("stale slot A FailJob must be fenced out: requeued=%v err=%v", req, err)
	}
	if completed, err := db.CompleteJob(ctx, slotA.ID, "node-1", slotA.Attempt, "libx264", 1, 1); err != nil || completed {
		t.Fatalf("stale slot A CompleteJob must be fenced out: completed=%v err=%v", completed, err)
	}

	// Active slot B (attempt=2) still owns and completes cleanly
	if owned, err := db.HeartbeatJob(ctx, slotB.ID, "node-1", slotB.Attempt, time.Minute, 80, 2, "libx264"); err != nil || !owned {
		t.Fatalf("active slot B heartbeat should succeed: owned=%v err=%v", owned, err)
	}
	if completed, err := db.CompleteJob(ctx, slotB.ID, "node-1", slotB.Attempt, "libx264", 1234, 2.5); err != nil || !completed {
		t.Fatalf("active slot B CompleteJob should succeed: completed=%v err=%v", completed, err)
	}
}

// Regression test for review finding P0-5 (PoC H-4):
// Read-only S3 credentials (HEAD ok, LIST/PUT/DELETE 403) MUST NOT delete media_items, watch_progress,
// cancel queued jobs, or enqueue transcode jobs.
func TestRegression_ReadOnlyCredsCannotMutateDBOrEnqueueTranscode(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			if r.URL.Path == "/b1" || r.URL.Path == "/b1/movie.mp4" {
				w.Header().Set("ETag", `"etag-ro"`)
				w.Header().Set("Content-Length", "12")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>denied</Message></Error>`))
	}))
	defer stub.Close()

	db, err := OpenDB(filepath.Join(t.TempDir(), "ro.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	id := MakeMediaID("b1", "movie.mp4")
	if err := db.Upsert(&MediaRecord{
		ID: id, Bucket: "b1", ObjectKey: "movie.mp4", ETag: "etag-ro", SizeBytes: 12,
		Width: 1280, Height: 720, VideoCodec: "h264", AudioCodec: "aac", LastModified: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	_ = db.SaveProgress(id, "viewer-1", 42, 100)
	if ok, _, err := db.EnqueueJob(context.Background(), &TranscodeJobRecord{
		Bucket: "b1", ObjectKey: "movie.mp4", ETag: "etag-ro", Mode: "h264", MaxAttempts: 3, CredCipher: "x",
	}); err != nil || !ok {
		t.Fatalf("seed enqueue: %v", err)
	}

	cfg := &Config{
		Role: "api", S3Endpoints: []string{stub.URL}, S3PublicEndpoint: stub.URL,
		S3Region: "us-east-1", S3UsePathStyle: true, S3PresignTTL: time.Hour,
		DerivedPrefix: ".stream-media", AccessLogDisabled: true,
	}
	codec, _ := NewTokenCodec(deriveMasterKey(strings.Repeat("q", 48)))
	s3f := NewS3Factory(cfg)
	tc := NewTranscoder(cfg, s3f, db, codec)
	h := NewServer(cfg, s3f, db, tc, codec).Handler()

	// 1. DELETE /api/derived with read-only creds returns 403 and leaves DB completely intact
	delReq := httptest.NewRequest(http.MethodDelete, "/api/derived", bytes.NewBufferString(`{"bucket":"b1","object_key":"movie.mp4"}`))
	delReq.Header.Set("X-S3-Access-Key", "READONLY")
	delReq.Header.Set("X-S3-Secret-Key", "READONLY")
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read-only DELETE, got %d body=%s", delRec.Code, delRec.Body.String())
	}
	if _, err := db.Get("b1", "movie.mp4"); err != nil {
		t.Fatalf("media_items row was wrongly deleted by read-only creds: %v", err)
	}
	if prog, err := db.GetProgress(id, "viewer-1"); err != nil || prog.Position != 42 {
		t.Fatalf("watch_progress was wrongly deleted by read-only creds: %+v err=%v", prog, err)
	}
	if st, _ := db.QueueStats(context.Background()); st.Queued != 1 {
		t.Fatalf("queued job was wrongly cancelled by read-only creds: stats=%+v", st)
	}

	// 2. POST /api/transcode with read-only creds returns 403 before enqueuing
	tcReq := httptest.NewRequest(http.MethodPost, "/api/transcode", bytes.NewBufferString(`{"bucket":"b1","object_key":"movie.mp4","mode":"h265"}`))
	tcReq.Header.Set("X-S3-Access-Key", "READONLY")
	tcReq.Header.Set("X-S3-Secret-Key", "READONLY")
	tcRec := httptest.NewRecorder()
	h.ServeHTTP(tcRec, tcReq)
	if tcRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read-only POST /api/transcode, got %d body=%s", tcRec.Code, tcRec.Body.String())
	}
	if st, _ := db.QueueStats(context.Background()); st.Queued != 1 {
		t.Fatalf("read-only transcode should not enqueue a new job: stats=%+v", st)
	}
}

// Regression test for review finding 4.4 (PoC M-4):
// Client-side cancellation or request timeout (e.g. player seek/abort) MUST NOT flip S3 activeEndpoint.
func TestRegression_ClientCancelDoesNotTriggerS3Failover(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer slow.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer healthy.Close()

	cfg := &Config{S3Endpoints: []string{slow.URL, healthy.URL}, S3Region: "us-east-1", S3UsePathStyle: true}
	f := NewS3Factory(cfg)
	cli, _ := f.ForCreds(context.Background(), "AK", "SK")

	for i := 0; i < s3FailoverThreshold+2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_, _ = cli.HeadObject(ctx, "b", "k")
		cancel()
	}
	if f.ActiveEndpoint() != slow.URL {
		t.Fatalf("client-side timeouts must NEVER trigger failover: flipped from %s to %s", slow.URL, f.ActiveEndpoint())
	}
}

func TestKeyRingRotationMaxPlayTTLAndTailBuffer(t *testing.T) {
	s1 := strings.Repeat("1", 48)
	s2 := strings.Repeat("2", 48)
	ringOld, err := parseTokenKeyRing("k1:" + s1)
	if err != nil {
		t.Fatalf("parse ringOld: %v", err)
	}
	ringRotated, err := parseTokenKeyRing("k2:" + s2 + ",k1:" + s1)
	if err != nil {
		t.Fatalf("parse ringRotated: %v", err)
	}
	cOld, _ := NewTokenCodecFromKeyRing(ringOld, "v2")
	cNew, _ := NewTokenCodecFromKeyRing(ringRotated, "v2")

	tokOld, err := cOld.Seal(PlayTokenPayload{AK: "AK1", SK: "SK1", Bucket: "b", ETag: "e", Exp: time.Now().Add(time.Hour).Unix()})
	if err != nil || !strings.HasPrefix(tokOld, "v2.k1.") {
		t.Fatalf("expected v2.k1. token, got %q err=%v", tokOld, err)
	}
	tokNew, err := cNew.Seal(PlayTokenPayload{AK: "AK2", SK: "SK2", Bucket: "b", ETag: "e", Exp: time.Now().Add(time.Hour).Unix()})
	if err != nil || !strings.HasPrefix(tokNew, "v2.k2.") {
		t.Fatalf("expected v2.k2. token, got %q err=%v", tokNew, err)
	}
	// Rotated ring decrypts BOTH k1 and k2 tokens seamlessly
	if p, err := cNew.Open(tokOld); err != nil || p.AK != "AK1" {
		t.Fatalf("rotated ring failed to open k1 token: p=%+v err=%v", p, err)
	}
	if p, err := cNew.Open(tokNew); err != nil || p.AK != "AK2" {
		t.Fatalf("rotated ring failed to open k2 token: p=%+v err=%v", p, err)
	}
	if _, err := cOld.Open(tokNew); err != ErrInvalidToken {
		t.Fatalf("old ring must reject unknown kid k2, got %v", err)
	}

	// Bounded tailBuffer retains only last N bytes
	tb := newTailBuffer(16)
	_, _ = tb.Write([]byte("0123456789abcdefghijklmnopqrstuvwxyz"))
	if got := tb.String(); got != "klmnopqrstuvwxyz" {
		t.Fatalf("tailBuffer got %q want klmnopqrstuvwxyz", got)
	}
}

func TestProbeNegCacheRateLimitQuotaMetricsAndRedactedLogs(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("ETag", `"etag-neg"`)
			w.Header().Set("Content-Length", "16")
			w.WriteHeader(http.StatusOK)
		case http.MethodPut, http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>b1</Name><IsTruncated>false</IsTruncated></ListBucketResult>`))
		}
	}))
	defer stub.Close()

	db, err := OpenDB(filepath.Join(t.TempDir(), "obs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cfg := &Config{
		Role:                "api",
		S3Endpoints:         []string{stub.URL},
		S3PublicEndpoint:    stub.URL,
		S3Region:            "us-east-1",
		S3UsePathStyle:      true,
		S3PresignTTL:        2 * time.Hour,
		MaxPlayTTL:          4 * time.Hour,
		DerivedPrefix:       ".stream-media",
		ProbeConcurrency:    2,
		ProbeNegCacheTTL:    time.Minute,
		RateLimitRPS:        0.5,
		RateLimitBurst:      3,
		TenantMaxActiveJobs: 1,
		AccessLogDisabled:   true,
	}
	codec, _ := NewTokenCodec(deriveMasterKey(strings.Repeat("m", 48)))
	s3f := NewS3Factory(cfg)
	tc := NewTranscoder(cfg, s3f, db, codec)
	srv := NewServer(cfg, s3f, db, tc, codec)

	var probeCalls atomic.Int32
	srv.probeFunc = func(ctx context.Context, mediaURL, objectKey string) (*probe.Result, error) {
		probeCalls.Add(1)
		return nil, context.DeadlineExceeded
	}
	h := srv.Handler()

	// 1. Probe negative cache: 2 consecutive POST /api/play on broken object only invoke probeFunc ONCE
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/play", bytes.NewBufferString(`{"bucket":"b1","object_key":"bad.bin","ttl_sec":86400}`))
		req.Header.Set("X-S3-Access-Key", "AK_RL")
		req.Header.Set("X-S3-Secret-Key", "SK_RL")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("play #%d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
		// Verify MAX_PLAY_TTL (4h) clamped requested 86400s (24h)
		var pj map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &pj)
		exp, _ := time.Parse(time.RFC3339, pj["expires_at"].(string))
		if time.Until(exp) > 4*time.Hour+5*time.Second {
			t.Fatalf("ttl_sec=86400 was not clamped to MaxPlayTTL=4h: expires_at=%s", exp)
		}
	}
	if probeCalls.Load() != 1 {
		t.Fatalf("expected probeFunc called once due to negative cache, got %d", probeCalls.Load())
	}

	// 2. Per-AK rate limit: burst=3, 2 already used -> 3rd passes, 4th gets 429
	req3 := httptest.NewRequest(http.MethodPost, "/api/play", bytes.NewBufferString(`{"bucket":"b1","object_key":"bad.bin"}`))
	req3.Header.Set("X-S3-Access-Key", "AK_RL")
	req3.Header.Set("X-S3-Secret-Key", "SK_RL")
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("3rd burst call expected 200, got %d", rec3.Code)
	}
	req4 := httptest.NewRequest(http.MethodPost, "/api/play", bytes.NewBufferString(`{"bucket":"b1","object_key":"bad.bin"}`))
	req4.Header.Set("X-S3-Access-Key", "AK_RL")
	req4.Header.Set("X-S3-Secret-Key", "SK_RL")
	rec4 := httptest.NewRecorder()
	h.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusTooManyRequests {
		t.Fatalf("4th burst call expected 429 rate limit, got %d", rec4.Code)
	}

	// 3. Per-tenant active job quota: seed 1 queued job for b1 -> POST /api/transcode returns 429
	_ = db.Upsert(&MediaRecord{
		ID: MakeMediaID("b1", "v1.mp4"), Bucket: "b1", ObjectKey: "v1.mp4", ETag: "etag-neg", SizeBytes: 16,
		Width: 1280, Height: 720, VideoCodec: "h264", AudioCodec: "aac", LastModified: time.Now().UTC(),
	})
	_, _, _ = db.EnqueueJob(context.Background(), &TranscodeJobRecord{
		Bucket: "b1", ObjectKey: "other.mp4", ETag: "etag-other", Mode: "h264", MaxAttempts: 2, CredCipher: "x",
	})
	tcReq := httptest.NewRequest(http.MethodPost, "/api/transcode", bytes.NewBufferString(`{"bucket":"b1","object_key":"v1.mp4","mode":"h264"}`))
	tcReq.Header.Set("X-S3-Access-Key", "AK_QUOTA")
	tcReq.Header.Set("X-S3-Secret-Key", "SK_QUOTA")
	tcRec := httptest.NewRecorder()
	h.ServeHTTP(tcRec, tcReq)
	if tcRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 tenant transcode quota exceeded, got %d body=%s", tcRec.Code, tcRec.Body.String())
	}

	// 4. Prometheus /metrics endpoint exposes core series
	mRec := httptest.NewRecorder()
	h.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := mRec.Body.String()
	if mRec.Code != http.StatusOK || !strings.Contains(body, "s3gw_http_requests_total") || !strings.Contains(body, "s3gw_queue_queued 1") {
		t.Fatalf("unexpected /metrics output: code=%d body=%s", mRec.Code, body)
	}

	// 5. Access log redacts /api/p/{token}/... and never logs raw AK/SK
	var logged string
	obsH := withObservability(nil, true, func(line string) { logged = line }, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	rLog := httptest.NewRequest(http.MethodGet, "/api/p/v2.SUPERSECRETTOKEN12345/cmaf/seg.m4s", nil)
	rLog.Header.Set("X-S3-Access-Key", "RAW_ACCESS_KEY_NEVER_LOG")
	obsH.ServeHTTP(httptest.NewRecorder(), rLog)
	if strings.Contains(logged, "SUPERSECRETTOKEN12345") || strings.Contains(logged, "RAW_ACCESS_KEY_NEVER_LOG") || !strings.Contains(logged, "/api/p/[redacted]/cmaf/seg.m4s") {
		t.Fatalf("access log leaked token/AK or did not redact properly: %s", logged)
	}
}

func TestNormalizeHLSManifestsAndMime(t *testing.T) {
	// 1. Verify .m4s MIME uses video/mp4 for Safari / AVFoundation compatibility
	for _, tc := range []struct {
		name string
		want string
	}{
		{"init-stream0.m4s", "video/mp4"},
		{"chunk-stream0-00001.m4s", "video/mp4"},
		{"demo.mp4", "video/mp4"},
		{"master.m3u8", "application/vnd.apple.mpegurl"},
		{"manifest.mpd", "application/dash+xml"},
	} {
		if got := mimeForDerived(tc.name); got != tc.want {
			t.Fatalf("mimeForDerived(%q) = %q, want %q", tc.name, got, tc.want)
		}
	}

	// 2. Verify FFmpeg CMAF HLS manifests are upgraded to Safari-compliant RFC 8216 tags
	dir := t.TempDir()
	masterOrig := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:7",
		`#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="group_A1",NAME="audio_1",DEFAULT=YES,CHANNELS="2",URI="media_1.m3u8"`,
		`#EXT-X-STREAM-INF:BANDWIDTH=1200000,RESOLUTION=1280x720,CODECS="hvc1,mp4a.40.2",AUDIO="group_A1"`,
		"media_0.m3u8",
		"",
	}, "\n")
	mediaOrig := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:6",
		"#EXT-X-TARGETDURATION:4",
		"#EXT-X-MEDIA-SEQUENCE:0",
		`#EXT-X-MAP:URI="init-stream0.m4s"`,
		"#EXTINF:4.000000,",
		"chunk-stream0-00001.m4s",
		"#EXT-X-ENDLIST",
		"",
	}, "\n")
	tsMediaOrig := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:3",
		"#EXT-X-TARGETDURATION:4",
		"#EXTINF:4.0,",
		"seg0.ts",
		"#EXT-X-ENDLIST",
		"",
	}, "\n")

	if err := os.WriteFile(filepath.Join(dir, "master.m3u8"), []byte(masterOrig), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "media_0.m3u8"), []byte(mediaOrig), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "legacy_ts.m3u8"), []byte(tsMediaOrig), 0o644); err != nil {
		t.Fatal(err)
	}

	normalizeHEVCManifests(dir)
	normalizeHLSManifests(dir)

	master1, err := os.ReadFile(filepath.Join(dir, "master.m3u8"))
	if err != nil {
		t.Fatal(err)
	}
	mStr := string(master1)
	if !strings.Contains(mStr, "#EXT-X-INDEPENDENT-SEGMENTS\n") {
		t.Fatalf("master.m3u8 missing #EXT-X-INDEPENDENT-SEGMENTS:\n%s", mStr)
	}
	if !strings.Contains(mStr, "DEFAULT=YES,AUTOSELECT=YES") {
		t.Fatalf("master.m3u8 missing AUTOSELECT=YES on default audio:\n%s", mStr)
	}
	if !strings.Contains(mStr, `CODECS="hvc1.1.6.L120.90,mp4a.40.2"`) {
		t.Fatalf("master.m3u8 missing normalized HEVC CODECS:\n%s", mStr)
	}

	media1, err := os.ReadFile(filepath.Join(dir, "media_0.m3u8"))
	if err != nil {
		t.Fatal(err)
	}
	pStr := string(media1)
	if !strings.Contains(pStr, "#EXT-X-VERSION:7\n") || strings.Contains(pStr, "#EXT-X-VERSION:6") {
		t.Fatalf("media_0.m3u8 did not upgrade version to 7:\n%s", pStr)
	}
	if !strings.Contains(pStr, "#EXT-X-PLAYLIST-TYPE:VOD\n") {
		t.Fatalf("media_0.m3u8 missing #EXT-X-PLAYLIST-TYPE:VOD:\n%s", pStr)
	}

	ts1, err := os.ReadFile(filepath.Join(dir, "legacy_ts.m3u8"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(ts1), "#EXT-X-VERSION:3\n") || !strings.Contains(string(ts1), "#EXT-X-PLAYLIST-TYPE:VOD\n") {
		t.Fatalf("non-fMP4 playlist should preserve version 3 and add VOD:\n%s", string(ts1))
	}

	// 3. Idempotency: running normalizeHLSManifests again produces identical bytes
	normalizeHLSManifests(dir)
	master2, _ := os.ReadFile(filepath.Join(dir, "master.m3u8"))
	media2, _ := os.ReadFile(filepath.Join(dir, "media_0.m3u8"))
	if string(master2) != mStr {
		t.Fatalf("master.m3u8 normalization is not idempotent:\nfirst:\n%s\nsecond:\n%s", mStr, string(master2))
	}
	if string(media2) != pStr {
		t.Fatalf("media_0.m3u8 normalization is not idempotent:\nfirst:\n%s\nsecond:\n%s", pStr, string(media2))
	}
}
