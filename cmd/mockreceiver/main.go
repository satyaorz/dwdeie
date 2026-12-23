package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/satyaorz/dwdeie/internal/signing"
)

// Chaos mock webhook receiver for testing retries, DLQ, HMAC signature verification,
// idempotent event handling, latency spikes, 500s, and 429 rate limits.
func main() {
	addr := flag.String("addr", ":9090", "listen address")
	secret := flag.String("secret", "", "optional HMAC secret to verify X-Webhook-Signature")
	fail500Rate := flag.Float64("fail-500-rate", 0.0, "probability (0..1) of returning 500")
	fail429Rate := flag.Float64("fail-429-rate", 0.0, "probability (0..1) of returning 429")
	fail400Rate := flag.Float64("fail-400-rate", 0.0, "probability (0..1) of returning 400 (permanent)")
	minDelay := flag.Duration("min-delay", 0, "minimum injected latency")
	maxDelay := flag.Duration("max-delay", 0, "maximum injected latency")
	dedupe := flag.Bool("dedupe", true, "track X-Event-ID to demonstrate idempotent consumption")
	flag.Parse()

	var (
		totalReceived atomic.Int64
		total200      atomic.Int64
		total400      atomic.Int64
		total429      atomic.Int64
		total500      atomic.Int64
		totalDupes    atomic.Int64
		totalSigFail  atomic.Int64

		mu   sync.Mutex
		seen = make(map[string]time.Time)
	)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		totalReceived.Add(1)

		body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		if *secret != "" {
			sig := r.Header.Get(signing.HeaderSignature)
			if err := signing.Verify(*secret, body, sig, time.Now().UTC(), signing.DefaultTolerance); err != nil {
				totalSigFail.Add(1)
				log.Printf("signature verification failed: %v", err)
				http.Error(w, "invalid signature: "+err.Error(), http.StatusUnauthorized)
				return
			}
		}

		if *maxDelay > 0 && *maxDelay >= *minDelay {
			jitterRange := *maxDelay - *minDelay
			delay := *minDelay
			if jitterRange > 0 {
				delay += time.Duration(rand.Int64N(int64(jitterRange) + 1))
			}
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}

		p := rand.Float64()
		switch {
		case p < *fail400Rate:
			total400.Add(1)
			http.Error(w, "injected permanent 400 error", http.StatusBadRequest)
			return
		case p < *fail400Rate+*fail429Rate:
			total429.Add(1)
			w.Header().Set("Retry-After", "2")
			http.Error(w, "injected 429 rate limit", http.StatusTooManyRequests)
			return
		case p < *fail400Rate+*fail429Rate+*fail500Rate:
			total500.Add(1)
			http.Error(w, "injected 500 server error", http.StatusInternalServerError)
			return
		}

		eventID := r.Header.Get(signing.HeaderEventID)
		isDuplicate := false
		if *dedupe && eventID != "" {
			mu.Lock()
			if _, ok := seen[eventID]; ok {
				isDuplicate = true
			} else {
				seen[eventID] = time.Now().UTC()
			}
			mu.Unlock()
		}
		if isDuplicate {
			totalDupes.Add(1)
		}
		total200.Add(1)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"received":  true,
			"event_id":  eventID,
			"duplicate": isDuplicate,
		})
	})

	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		unique := len(seen)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int64{
			"total_received": totalReceived.Load(),
			"unique_events":  int64(unique),
			"duplicates":     totalDupes.Load(),
			"status_200":     total200.Load(),
			"status_400":     total400.Load(),
			"status_429":     total429.Load(),
			"status_500":     total500.Load(),
			"sig_failures":   totalSigFail.Load(),
		})
	})

	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		totalReceived.Store(0)
		total200.Store(0)
		total400.Store(0)
		total429.Store(0)
		total500.Store(0)
		totalDupes.Store(0)
		totalSigFail.Store(0)
		mu.Lock()
		clear(seen)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("mock receiver listening on %s (500=%.2f 429=%.2f 400=%.2f delay=%s..%s dedupe=%v)",
		*addr, *fail500Rate, *fail429Rate, *fail400Rate, *minDelay, *maxDelay, *dedupe)
	log.Fatal(srv.ListenAndServe())
}
