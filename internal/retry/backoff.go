package retry

import (
	"math"
	"math/rand/v2"
	"time"
)

type Outcome int

const (
	OutcomeSuccess Outcome = iota
	OutcomeRetryable
	OutcomePermanent
)

// ClassifyHTTPStatus maps an HTTP response status code to delivery outcome.
// 2xx = delivered; 408/429/5xx = transient retry; other 4xx = permanent DLQ.
func ClassifyHTTPStatus(statusCode int) Outcome {
	if statusCode >= 200 && statusCode <= 299 {
		return OutcomeSuccess
	}
	if statusCode == 408 || statusCode == 429 || statusCode >= 500 {
		return OutcomeRetryable
	}
	return OutcomePermanent
}

// NextDelay computes exponential backoff with equal jitter:
//
//	cap = min(maxDelay, base * 2^(attempt-1))
//	delay = cap/2 + rand(0, cap/2)
//
// Equal jitter guarantees a meaningful minimum wait while spreading out
// simultaneous retries to avoid thundering herds.
func NextDelay(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	if maxDelay < base {
		maxDelay = base
	}

	exp := math.Pow(2, float64(attempt-1))
	capped := time.Duration(float64(base) * exp)
	if capped <= 0 || capped > maxDelay || math.IsInf(exp, 0) {
		capped = maxDelay
	}

	half := capped / 2
	if half <= 0 {
		return capped
	}
	jitter := time.Duration(rand.Int64N(int64(half) + 1))
	return half + jitter
}
