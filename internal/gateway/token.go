package gateway

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"time"
)

var (
	ErrInvalidToken = errors.New("invalid play token")
	ErrExpiredToken = errors.New("play token expired")

	jobCredAAD = []byte("s3gw-job-cred-v1")
)

type PlayTokenPayload struct {
	AK     string `json:"a"`
	SK     string `json:"s"`
	Bucket string `json:"b"`
	ETag   string `json:"e"`
	Exp    int64  `json:"x"`
}

// JobCredPayload holds ephemeral encrypted S3 credentials for async worker execution.
// Sealed with distinct AAD so a job credential cipher can never be used as a play token and vice versa.
type JobCredPayload struct {
	AK     string `json:"a"`
	SK     string `json:"s"`
	Bucket string `json:"b"`
	Exp    int64  `json:"x"`
}

type TokenCodec struct {
	aead cipher.AEAD
}

func NewTokenCodec(key [32]byte) (*TokenCodec, error) {
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &TokenCodec{aead: aead}, nil
}

func (tc *TokenCodec) sealWithAAD(v any, aad []byte) (string, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, tc.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := tc.aead.Seal(nonce, nonce, plain, aad)
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (tc *TokenCodec) openWithAAD(token string, aad []byte, out any) error {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return ErrInvalidToken
	}
	ns := tc.aead.NonceSize()
	if len(raw) <= ns {
		return ErrInvalidToken
	}
	plain, err := tc.aead.Open(nil, raw[:ns], raw[ns:], aad)
	if err != nil {
		return ErrInvalidToken
	}
	if err := json.Unmarshal(plain, out); err != nil {
		return ErrInvalidToken
	}
	return nil
}

func (tc *TokenCodec) Seal(p PlayTokenPayload) (string, error) {
	return tc.sealWithAAD(p, nil)
}

func (tc *TokenCodec) Open(token string) (*PlayTokenPayload, error) {
	var p PlayTokenPayload
	if err := tc.openWithAAD(token, nil, &p); err != nil {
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
	return tc.sealWithAAD(p, jobCredAAD)
}

func (tc *TokenCodec) OpenJobCred(cipherText string) (*JobCredPayload, error) {
	var p JobCredPayload
	if err := tc.openWithAAD(cipherText, jobCredAAD, &p); err != nil {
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
