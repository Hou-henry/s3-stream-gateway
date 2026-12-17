package gateway

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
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
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/docs/shaka-player.compiled.js") {
		t.Fatalf("GET /docs unexpected status=%d len=%d", rec.Code, rec.Body.Len())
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

	// 2. Claim by worker-A & verify heartbeat fencing
	claimed, err := st.ClaimNextJob(ctx, "worker-A", 10*time.Second)
	if err != nil || claimed == nil || claimed.ID != j1.ID || claimed.Attempt != 1 {
		t.Fatalf("ClaimNextJob mismatch: got=%+v err=%v", claimed, err)
	}
	if owned, err := st.HeartbeatJob(ctx, j1.ID, "worker-A", 10*time.Second, 35, 12.5, "libx265"); err != nil || !owned {
		t.Fatalf("HeartbeatJob by owner failed: owned=%v err=%v", owned, err)
	}
	if owned, err := st.HeartbeatJob(ctx, j1.ID, "worker-B", 10*time.Second, 50, 15.0, "libx265"); err != nil || owned {
		t.Fatalf("HeartbeatJob by non-owner should fail fencing: owned=%v err=%v", owned, err)
	}

	// 3. Simulate transient failure -> retry requeue -> worker-B claims attempt 2 -> complete & wipe cred
	requeued, err := st.FailJob(ctx, j1.ID, "worker-A", "libx265", 13.0, "transient network", true, 5*time.Millisecond)
	if err != nil || !requeued {
		t.Fatalf("FailJob retryable should requeue: requeued=%v err=%v", requeued, err)
	}
	time.Sleep(1100 * time.Millisecond)

	claimed2, err := st.ClaimNextJob(ctx, "worker-B", 10*time.Second)
	if err != nil || claimed2 == nil || claimed2.ID != j1.ID || claimed2.Attempt != 2 || claimed2.CredCipher != "cipher-secret-1" {
		t.Fatalf("second ClaimNextJob mismatch: got=%+v err=%v", claimed2, err)
	}
	if err := st.CompleteJob(ctx, j1.ID, "worker-B", "libx265", 99999, 22.4); err != nil {
		t.Fatalf("CompleteJob: %v", err)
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
