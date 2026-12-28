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

	playTokenAAD = []byte("s3gw-play-token-v2")
	jobCredAAD   = []byte("s3gw-job-cred-v2")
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
	playAEAD cipher.AEAD
	credAEAD cipher.AEAD
}

func NewTokenCodec(masterKey [32]byte) (*TokenCodec, error) {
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

	return &TokenCodec{
		playAEAD: playAEAD,
		credAEAD: credAEAD,
	}, nil
}

func sealWithAEAD(aead cipher.AEAD, v any, aad []byte) (string, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := aead.Seal(nonce, nonce, plain, aad)
	return tokenVersionPrefix + base64.RawURLEncoding.EncodeToString(sealed), nil
}

func openWithAEAD(aead cipher.AEAD, token string, aad []byte, out any) error {
	if len(token) == 0 || len(token) > maxTokenEncodedLen {
		return ErrInvalidToken
	}
	encoded, ok := strings.CutPrefix(token, tokenVersionPrefix)
	if !ok || len(encoded) == 0 {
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
	return sealWithAEAD(tc.playAEAD, p, playTokenAAD)
}

func (tc *TokenCodec) Open(token string) (*PlayTokenPayload, error) {
	var p PlayTokenPayload
	if err := openWithAEAD(tc.playAEAD, token, playTokenAAD, &p); err != nil {
		return nil, err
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
	return sealWithAEAD(tc.credAEAD, p, jobCredAAD)
}

func (tc *TokenCodec) OpenJobCred(cipherText string) (*JobCredPayload, error) {
	var p JobCredPayload
	if err := openWithAEAD(tc.credAEAD, cipherText, jobCredAAD, &p); err != nil {
		return nil, err
	}
	if p.AK == "" || p.SK == "" || p.Bucket == "" {
		return nil, ErrInvalidToken
	}
	if time.Now().Unix() > p.Exp {
		return nil, ErrExpiredToken
	}
	return &p, nil
}
