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
)

type PlayTokenPayload struct {
	AK     string `json:"a"`
	SK     string `json:"s"`
	Bucket string `json:"b"`
	ETag   string `json:"e"`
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

func (tc *TokenCodec) Seal(p PlayTokenPayload) (string, error) {
	plain, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, tc.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := tc.aead.Seal(nonce, nonce, plain, nil)
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (tc *TokenCodec) Open(token string) (*PlayTokenPayload, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, ErrInvalidToken
	}
	ns := tc.aead.NonceSize()
	if len(raw) <= ns {
		return nil, ErrInvalidToken
	}
	plain, err := tc.aead.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return nil, ErrInvalidToken
	}
	var p PlayTokenPayload
	if err := json.Unmarshal(plain, &p); err != nil {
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
