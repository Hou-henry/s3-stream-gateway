package gateway

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
)

const (
	maxTokenEncodedLen = 4096
	tokenVersionPrefix = "v2."
)

var (
	ErrInvalidToken = errors.New("invalid play token")
	ErrExpiredToken = errors.New("play token expired")

	playTokenAAD   = []byte("s3gw-play-token-v2")
	jobCredAAD     = []byte("s3gw-job-cred-v2")
	legacyCredAAD  = []byte("s3gw-job-cred-v1")
)

type PlayTokenPayload struct {
	AK     string `json:"a"`
	SK     string `json:"s"`
	Bucket string `json:"b"`
	ETag   string `json:"e"`
	Exp    int64  `json:"x"`
}

// JobCredPayload holds ephemeral encrypted S3 credentials for async worker execution.
// Sealed with an independent HKDF-derived subkey and distinct AAD so a job credential cipher
// can never be opened as a play token and vice versa.
type JobCredPayload struct {
	AK     string `json:"a"`
	SK     string `json:"s"`
	Bucket string `json:"b"`
	Exp    int64  `json:"x"`
}

type TokenCodec struct {
	playAEAD    cipher.AEAD
	credAEAD    cipher.AEAD
	legacyAEAD  cipher.AEAD // optional v3.0 (v1) compatibility reader/writer for zero-downtime rolling upgrades
	signVersion string      // "v2" (default) or "v1"
}

func NewTokenCodec(masterKey [32]byte) (*TokenCodec, error) {
	return NewTokenCodecWithCompat(masterKey, [32]byte{}, "v2")
}

// NewTokenCodecWithCompat initializes v2 HKDF-derived AES-256-GCM subkeys plus optional v1 (v3.0)
// legacy decryption fallback so rolling upgrades from v3.0 -> v3.1 cause zero 401 errors.
func NewTokenCodecWithCompat(masterKey, legacyKey [32]byte, signVersion string) (*TokenCodec, error) {
	playSubKey := hkdfSHA25632(masterKey[:], []byte("s3gw-subkey-salt-v2"), []byte("play-token-aes256gcm"))
	credSubKey := hkdfSHA25632(masterKey[:], []byte("s3gw-subkey-salt-v2"), []byte("job-cred-aes256gcm"))

	playBlock, err := aes.NewCipher(playSubKey[:])
	if err != nil {
		return nil, err
	}
	playAEAD, err := cipher.NewGCM(playBlock)
	if err != nil {
		return nil, err
	}

	credBlock, err := aes.NewCipher(credSubKey[:])
	if err != nil {
		return nil, err
	}
	credAEAD, err := cipher.NewGCM(credBlock)
	if err != nil {
		return nil, err
	}

	var legacyAEAD cipher.AEAD
	var zero [32]byte
	if legacyKey != zero {
		lb, err := aes.NewCipher(legacyKey[:])
		if err != nil {
			return nil, err
		}
		legacyAEAD, err = cipher.NewGCM(lb)
		if err != nil {
			return nil, err
		}
	}

	if signVersion != "v1" {
		signVersion = "v2"
	}
	return &TokenCodec{
		playAEAD:    playAEAD,
		credAEAD:    credAEAD,
		legacyAEAD:  legacyAEAD,
		signVersion: signVersion,
	}, nil
}

func sealRaw(aead cipher.AEAD, prefix string, v any, aad []byte) (string, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := aead.Seal(nonce, nonce, plain, aad)
	return prefix + base64.RawURLEncoding.EncodeToString(sealed), nil
}

func openRaw(aead cipher.AEAD, encoded string, aad []byte, out any) error {
	if len(encoded) == 0 {
		return ErrInvalidToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return ErrInvalidToken
	}
	ns := aead.NonceSize()
	if len(raw) <= ns {
		return ErrInvalidToken
	}
	plain, err := aead.Open(nil, raw[:ns], raw[ns:], aad)
	if err != nil {
		return ErrInvalidToken
	}
	if err := json.Unmarshal(plain, out); err != nil {
		return ErrInvalidToken
	}
	return nil
}

func (tc *TokenCodec) Seal(p PlayTokenPayload) (string, error) {
	if tc.signVersion == "v1" && tc.legacyAEAD != nil {
		return sealRaw(tc.legacyAEAD, "", p, nil)
	}
	return sealRaw(tc.playAEAD, tokenVersionPrefix, p, playTokenAAD)
}

func (tc *TokenCodec) Open(token string) (*PlayTokenPayload, error) {
	if len(token) == 0 || len(token) > maxTokenEncodedLen {
		return nil, ErrInvalidToken
	}
	var p PlayTokenPayload
	if encoded, ok := strings.CutPrefix(token, tokenVersionPrefix); ok {
		if err := openRaw(tc.playAEAD, encoded, playTokenAAD, &p); err != nil {
			return nil, err
		}
	} else if tc.legacyAEAD != nil {
		if err := openRaw(tc.legacyAEAD, token, nil, &p); err != nil {
			return nil, err
		}
	} else {
		return nil, ErrInvalidToken
	}
	if p.AK == "" || p.SK == "" || p.Bucket == "" || p.ETag == "" {
		return nil, ErrInvalidToken
	}
	if time.Now().Unix() > p.Exp {
		return nil, ErrExpiredToken
	}
	return &p, nil
}

func (tc *TokenCodec) SealJobCred(p JobCredPayload) (string, error) {
	if tc.signVersion == "v1" && tc.legacyAEAD != nil {
		return sealRaw(tc.legacyAEAD, "", p, legacyCredAAD)
	}
	return sealRaw(tc.credAEAD, tokenVersionPrefix, p, jobCredAAD)
}

func (tc *TokenCodec) OpenJobCred(cipherText string) (*JobCredPayload, error) {
	if len(cipherText) == 0 || len(cipherText) > maxTokenEncodedLen {
		return nil, ErrInvalidToken
	}
	var p JobCredPayload
	if encoded, ok := strings.CutPrefix(cipherText, tokenVersionPrefix); ok {
		if err := openRaw(tc.credAEAD, encoded, jobCredAAD, &p); err != nil {
			return nil, err
		}
	} else if tc.legacyAEAD != nil {
		if err := openRaw(tc.legacyAEAD, cipherText, legacyCredAAD, &p); err != nil {
			return nil, err
		}
	} else {
		return nil, ErrInvalidToken
	}
	if p.AK == "" || p.SK == "" || p.Bucket == "" {
		return nil, ErrInvalidToken
	}
	if time.Now().Unix() > p.Exp {
		return nil, ErrExpiredToken
	}
	return &p, nil
}
