package gateway

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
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

	playTokenAAD  = []byte("s3gw-play-token-v2")
	jobCredAAD    = []byte("s3gw-job-cred-v2")
	legacyCredAAD = []byte("s3gw-job-cred-v1")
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

type codecKeySlot struct {
	kid        string
	playAEAD   cipher.AEAD
	credAEAD   cipher.AEAD
	legacyAEAD cipher.AEAD
}

type TokenCodec struct {
	primary     codecKeySlot
	byKID       map[string]codecKeySlot
	allSlots    []codecKeySlot
	signVersion string // "v2" (default) or "v1"
}

func NewTokenCodec(masterKey [32]byte) (*TokenCodec, error) {
	return NewTokenCodecWithCompat(masterKey, [32]byte{}, "v2")
}

// NewTokenCodecWithCompat initializes a single-key codec with optional v1 (v3.0) fallback.
func NewTokenCodecWithCompat(masterKey, legacyKey [32]byte, signVersion string) (*TokenCodec, error) {
	return NewTokenCodecFromKeyRing([]TokenKeyEntry{{
		KID:       "",
		MasterKey: masterKey,
		LegacyKey: legacyKey,
	}}, signVersion)
}

// NewTokenCodecFromKeyRing supports zero-downtime key rotation via PLAY_TOKEN_SECRETS ("k2:...,k1:...").
// The first entry signs new tokens; all entries can decrypt tokens matching their kid (or legacy tokens).
func NewTokenCodecFromKeyRing(ring []TokenKeyEntry, signVersion string) (*TokenCodec, error) {
	if len(ring) == 0 {
		return nil, fmt.Errorf("token key ring cannot be empty")
	}
	var zero [32]byte
	byKID := make(map[string]codecKeySlot, len(ring))
	slots := make([]codecKeySlot, 0, len(ring))

	for _, entry := range ring {
		playSubKey := hkdfSHA25632(entry.MasterKey[:], []byte("s3gw-subkey-salt-v2"), []byte("play-token-aes256gcm"))
		credSubKey := hkdfSHA25632(entry.MasterKey[:], []byte("s3gw-subkey-salt-v2"), []byte("job-cred-aes256gcm"))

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
		if entry.LegacyKey != zero {
			lb, err := aes.NewCipher(entry.LegacyKey[:])
			if err != nil {
				return nil, err
			}
			legacyAEAD, err = cipher.NewGCM(lb)
			if err != nil {
				return nil, err
			}
		}

		slot := codecKeySlot{
			kid:        entry.KID,
			playAEAD:   playAEAD,
			credAEAD:   credAEAD,
			legacyAEAD: legacyAEAD,
		}
		slots = append(slots, slot)
		if _, exists := byKID[entry.KID]; !exists {
			byKID[entry.KID] = slot
		}
	}

	if signVersion != "v1" {
		signVersion = "v2"
	}
	return &TokenCodec{
		primary:     slots[0],
		byKID:       byKID,
		allSlots:    slots,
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

func (tc *TokenCodec) v2Prefix() string {
	if tc.primary.kid != "" {
		return tokenVersionPrefix + tc.primary.kid + "."
	}
	return tokenVersionPrefix
}

func (tc *TokenCodec) openV2(rest string, isCred bool, out any) error {
	// Format is either "<kid>.<b64>" (multi-key ring) or "<b64>" (single default key)
	if kid, b64, hasKID := strings.Cut(rest, "."); hasKID {
		slot, ok := tc.byKID[kid]
		if !ok {
			return ErrInvalidToken
		}
		if isCred {
			return openRaw(slot.credAEAD, b64, jobCredAAD, out)
		}
		return openRaw(slot.playAEAD, b64, playTokenAAD, out)
	}
	for _, slot := range tc.allSlots {
		var err error
		if isCred {
			err = openRaw(slot.credAEAD, rest, jobCredAAD, out)
		} else {
			err = openRaw(slot.playAEAD, rest, playTokenAAD, out)
		}
		if err == nil {
			return nil
		}
	}
	return ErrInvalidToken
}

func (tc *TokenCodec) openV1(token string, isCred bool, out any) error {
	var aad []byte
	if isCred {
		aad = legacyCredAAD
	}
	for _, slot := range tc.allSlots {
		if slot.legacyAEAD == nil {
			continue
		}
		if err := openRaw(slot.legacyAEAD, token, aad, out); err == nil {
			return nil
		}
	}
	return ErrInvalidToken
}

func (tc *TokenCodec) Seal(p PlayTokenPayload) (string, error) {
	if tc.signVersion == "v1" && tc.primary.legacyAEAD != nil {
		return sealRaw(tc.primary.legacyAEAD, "", p, nil)
	}
	return sealRaw(tc.primary.playAEAD, tc.v2Prefix(), p, playTokenAAD)
}

func (tc *TokenCodec) Open(token string) (*PlayTokenPayload, error) {
	if len(token) == 0 || len(token) > maxTokenEncodedLen {
		return nil, ErrInvalidToken
	}
	var p PlayTokenPayload
	if rest, ok := strings.CutPrefix(token, tokenVersionPrefix); ok {
		if err := tc.openV2(rest, false, &p); err != nil {
			return nil, err
		}
	} else {
		if err := tc.openV1(token, false, &p); err != nil {
			return nil, err
		}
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
	if tc.signVersion == "v1" && tc.primary.legacyAEAD != nil {
		return sealRaw(tc.primary.legacyAEAD, "", p, legacyCredAAD)
	}
	return sealRaw(tc.primary.credAEAD, tc.v2Prefix(), p, jobCredAAD)
}

func (tc *TokenCodec) OpenJobCred(cipherText string) (*JobCredPayload, error) {
	if len(cipherText) == 0 || len(cipherText) > maxTokenEncodedLen {
		return nil, ErrInvalidToken
	}
	var p JobCredPayload
	if rest, ok := strings.CutPrefix(cipherText, tokenVersionPrefix); ok {
		if err := tc.openV2(rest, true, &p); err != nil {
			return nil, err
		}
	} else {
		if err := tc.openV1(cipherText, true, &p); err != nil {
			return nil, err
		}
	}
	if p.AK == "" || p.SK == "" || p.Bucket == "" {
		return nil, ErrInvalidToken
	}
	if time.Now().Unix() > p.Exp {
		return nil, ErrExpiredToken
	}
	return &p, nil
}
