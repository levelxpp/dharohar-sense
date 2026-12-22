// Command smsmock is a fake SMS gateway for development and load tests.
//
// It behaves like a provider with an idempotency API: a repeated Idempotency-Key is
// not delivered again. It can inject failures (--fail-rate) and "lost responses"
// (--lost-rate: the message IS delivered but the caller sees a 504), which is the case
// that makes exactly-once delivery hard. GET /stats reports deliveries and how many
// keys were submitted more than once.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/cli"
)

type message struct {
	ID       string    `json:"id"`
	To       string    `json:"to"`
	Body     string    `json:"body"`
	At       time.Time `json:"at"`
	Attempts int       `json:"attempts"`
}

func main() {
	listen := flag.String("listen", cli.Env("SMSMOCK_LISTEN", ":9300"), "listen address")
	latency := flag.Duration("latency", 40*time.Millisecond, "simulated provider latency")
	failRate := flag.Float64("fail-rate", 0, "fraction of requests answered 503 (not delivered)")
	lostRate := flag.Float64("lost-rate", 0, "fraction delivered but answered 504 (response lost)")
	flag.Parse()

	var mu sync.Mutex
	byKey := map[string]*message{}
	var order []string
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	attempts, repeats := 0, 0

	http.HandleFunc("/send", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		var in struct{ To, Body string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || key == "" || !strings.HasPrefix(in.To, "+") {
			w.WriteHeader(400)
			fmt.Fprint(w, `{"error":"need Idempotency-Key and E.164 'to'"}`)
			return
		}
		time.Sleep(*latency)
		mu.Lock()
		defer mu.Unlock()
		attempts++
		roll := rng.Float64()
		if m, ok := byKey[key]; ok {
			repeats++
			m.Attempts++
			json.NewEncoder(w).Encode(m) // idempotent: same message, not sent again
			return
		}
		if roll < *failRate {
			w.WriteHeader(503)
			fmt.Fprint(w, `{"error":"carrier busy"}`)
			return
		}
		m := &message{ID: fmt.Sprintf("SM%08d", len(order)+1), To: in.To, Body: in.Body, At: time.Now(), Attempts: 1}
		byKey[key] = m
		order = append(order, key)
		if roll < *failRate+*lostRate {
			w.WriteHeader(504) // delivered, but the caller never learns it
			fmt.Fprint(w, `{"error":"gateway timeout"}`)
			return
		}
		json.NewEncoder(w).Encode(m)
	})
	http.HandleFunc("/messages/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/messages/")
		mu.Lock()
		m, ok := byKey[key]
		mu.Unlock()
		if !ok {
			w.WriteHeader(404)
			fmt.Fprint(w, `{"error":"not found"}`)
			return
		}
		json.NewEncoder(w).Encode(m)
	})
	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		json.NewEncoder(w).Encode(map[string]int{"delivered": len(order), "requests": attempts, "repeated_keys": repeats})
	})
	http.HandleFunc("/recent", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var out []*message
		for i := len(order) - 1; i >= 0 && len(out) < 50; i-- {
			out = append(out, byKey[order[i]])
		}
		json.NewEncoder(w).Encode(out)
	})
	log.Printf("smsmock on %s (latency %s, fail %.0f%%, lost %.0f%%)", *listen, *latency, *failRate*100, *lostRate*100)
	log.Fatal(http.ListenAndServe(*listen, nil))
}
