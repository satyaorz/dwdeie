package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderSignature = "X-Webhook-Signature"
	HeaderTimestamp = "X-Webhook-Timestamp"
	HeaderEventID   = "X-Event-ID"
	HeaderDelivery  = "X-Delivery-ID"

	DefaultTolerance = 5 * time.Minute
)

var (
	ErrMalformedSignature = errors.New("malformed webhook signature header")
	ErrTimestampExpired   = errors.New("webhook timestamp outside replay tolerance")
	ErrSignatureMismatch  = errors.New("webhook signature mismatch")
)

// Sign computes a Stripe-style signature header: t=<unix>,v1=<hex_hmac_sha256>.
// The signed message is "<timestamp>.<raw_payload>" to bind payload integrity
// and timestamp together, preventing replay attacks.
func Sign(secret string, payload []byte, ts time.Time) (header string, timestampStr string) {
	unix := ts.UTC().Unix()
	timestampStr = strconv.FormatInt(unix, 10)
	sig := computeMAC(secret, timestampStr, payload)
	return fmt.Sprintf("t=%s,v1=%s", timestampStr, sig), timestampStr
}

// Verify checks header format, timestamp freshness, and HMAC signature using
// constant-time comparison (hmac.Equal) to avoid timing side-channels.
func Verify(secret string, payload []byte, header string, now time.Time, tolerance time.Duration) error {
	tsStr, gotSig, err := parseHeader(header)
	if err != nil {
		return err
	}
	tsUnix, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return ErrMalformedSignature
	}
	signedAt := time.Unix(tsUnix, 0).UTC()
	diff := now.UTC().Sub(signedAt)
	if diff < 0 {
		diff = -diff
	}
	if tolerance > 0 && diff > tolerance {
		return ErrTimestampExpired
	}

	expectedHex := computeMAC(secret, tsStr, payload)
	expectedBytes, err := hex.DecodeString(expectedHex)
	if err != nil {
		return ErrSignatureMismatch
	}
	gotBytes, err := hex.DecodeString(gotSig)
	if err != nil {
		return ErrMalformedSignature
	}
	if !hmac.Equal(gotBytes, expectedBytes) {
		return ErrSignatureMismatch
	}
	return nil
}

func computeMAC(secret, timestamp string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func parseHeader(header string) (ts string, v1 string, err error) {
	parts := strings.Split(header, ",")
	for _, p := range parts {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			ts = kv[1]
		case "v1":
			v1 = kv[1]
		}
	}
	if ts == "" || v1 == "" {
		return "", "", ErrMalformedSignature
	}
	return ts, v1, nil
}
