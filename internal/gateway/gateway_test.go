package gateway

import (
	"crypto/sha256"
	"path/filepath"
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

	// Tampering any byte must fail authentication
	tampered := tok[:len(tok)-1] + "A"
	if tampered == tok {
		tampered = tok[:len(tok)-1] + "B"
	}
	if _, err := codec.Open(tampered); err != ErrInvalidToken {
		t.Fatalf("expected ErrInvalidToken for tampered token, got %v", err)
	}

	// Expired token must fail with ErrExpiredToken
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

func TestDBMultiBucketSameObjectKey(t *testing.T) {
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
		t.Fatalf("Upsert bucket-b same object_key failed: %v", err)
	}

	if n, _ := db.CountByETag("bucket-a", "etag-same"); n != 1 {
		t.Fatalf("expected CountByETag(bucket-a)=1, got %d", n)
	}
	if err := db.Delete(rA.ID); err != nil {
		t.Fatalf("Delete bucket-a: %v", err)
	}
	if n, _ := db.CountByETag("bucket-a", "etag-same"); n != 0 {
		t.Fatalf("expected bucket-a count=0 after delete, got %d", n)
	}
	if n, _ := db.CountByETag("bucket-b", "etag-same"); n != 1 {
		t.Fatalf("expected bucket-b count still 1, got %d", n)
	}
}

func TestScrubPresignedURLs(t *testing.T) {
	raw := `ffmpeg failed on http://10.19.1.93:8333/b/a.mp4?X-Amz-Credential=AKIA123&X-Amz-Signature=secret999 exit 1`
	got := scrubPresignedURLs(raw)
	if got == raw || got != `ffmpeg failed on http://10.19.1.93:8333/b/a.mp4?<redacted> exit 1` {
		t.Fatalf("unexpected scrubbed output: %q", got)
	}
}
