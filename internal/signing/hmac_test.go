package signing

import (
	"errors"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	secret := "whsec_test_secret"
	payload := []byte(`{"payment_id":"pay_123","amount":500}`)
	now := time.Unix(1700000000, 0).UTC()

	header, ts := Sign(secret, payload, now)
	if ts != "1700000000" {
		t.Fatalf("expected timestamp 1700000000, got %s", ts)
	}

	if err := Verify(secret, payload, header, now.Add(30*time.Second), DefaultTolerance); err != nil {
		t.Fatalf("expected valid signature, got error: %v", err)
	}
}

func TestVerifyRejectsTamperedPayload(t *testing.T) {
	secret := "whsec_test_secret"
	now := time.Unix(1700000000, 0).UTC()
	header, _ := Sign(secret, []byte(`{"amount":500}`), now)

	err := Verify(secret, []byte(`{"amount":99999}`), header, now, DefaultTolerance)
	if !errors.Is(err, ErrSignatureMismatch) {
		t.Fatalf("expected ErrSignatureMismatch, got %v", err)
	}
}

func TestVerifyRejectsWrongSecret(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	payload := []byte(`{"ok":true}`)
	header, _ := Sign("whsec_real", payload, now)

	err := Verify("whsec_wrong", payload, header, now, DefaultTolerance)
	if !errors.Is(err, ErrSignatureMismatch) {
		t.Fatalf("expected ErrSignatureMismatch, got %v", err)
	}
}

func TestVerifyRejectsStaleTimestamp(t *testing.T) {
	secret := "whsec_test_secret"
	payload := []byte(`{"ok":true}`)
	now := time.Unix(1700000000, 0).UTC()
	header, _ := Sign(secret, payload, now)

	err := Verify(secret, payload, header, now.Add(DefaultTolerance+time.Second), DefaultTolerance)
	if !errors.Is(err, ErrTimestampExpired) {
		t.Fatalf("expected ErrTimestampExpired, got %v", err)
	}
}

func TestVerifyRejectsMalformedHeader(t *testing.T) {
	err := Verify("whsec_secret", []byte(`{}`), "bad-header", time.Now().UTC(), DefaultTolerance)
	if !errors.Is(err, ErrMalformedSignature) {
		t.Fatalf("expected ErrMalformedSignature, got %v", err)
	}
}
