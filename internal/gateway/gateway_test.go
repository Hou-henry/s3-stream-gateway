package gateway

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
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
