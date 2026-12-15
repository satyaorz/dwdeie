package retry

import (
	"testing"
	"time"
)

func TestClassifyHTTPStatus(t *testing.T) {
	tests := []struct {
		code int
		want Outcome
	}{
		{200, OutcomeSuccess},
		{201, OutcomeSuccess},
		{204, OutcomeSuccess},
		{299, OutcomeSuccess},
		{400, OutcomePermanent},
		{401, OutcomePermanent},
		{403, OutcomePermanent},
		{404, OutcomePermanent},
		{410, OutcomePermanent},
		{408, OutcomeRetryable},
		{429, OutcomeRetryable},
		{500, OutcomeRetryable},
		{502, OutcomeRetryable},
		{503, OutcomeRetryable},
		{504, OutcomeRetryable},
	}

	for _, tc := range tests {
		got := ClassifyHTTPStatus(tc.code)
		if got != tc.want {
			t.Errorf("ClassifyHTTPStatus(%d) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestNextDelayBounds(t *testing.T) {
	base := time.Second
	maxDelay := 30 * time.Second

	for attempt := 1; attempt <= 10; attempt++ {
		d := NextDelay(attempt, base, maxDelay)
		if d <= 0 || d > maxDelay {
			t.Fatalf("attempt %d: delay %s outside (0, %s]", attempt, d, maxDelay)
		}
	}

	// Attempt 1 cap is 1s, so equal jitter lies in [500ms, 1s].
	for i := 0; i < 50; i++ {
		d := NextDelay(1, base, maxDelay)
		if d < 500*time.Millisecond || d > time.Second {
			t.Fatalf("attempt 1 delay %s outside [500ms, 1s]", d)
		}
	}
}
