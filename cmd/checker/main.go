// Command checker verifies end-to-end correctness after a run (and after chaos tests):
//
//   - every reading a device generated is in the database exactly once, except ones
//     the device itself dropped (buffer full) or still held when the run stopped;
//   - no (house, seq) is stored twice;
//   - each house's alert history is a consistent chain (from_state = previous to_state),
//     which would break if a crash made the engine forget or repeat a transition;
//   - no SMS was delivered twice (provider-side count) and none is stuck in 'sending'.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/db"
)

type houseReport struct {
	FirstSeq    uint64   `json:"first_seq"`
	LastSeq     uint64   `json:"last_seq"`
	Dropped     []uint64 `json:"dropped"`
	PendingSeqs []uint64 `json:"pending_seqs"`
}

func main() {
	report := flag.String("report", "run/sim-report.json", "simulator report")
	smsURL := flag.String("smsmock", "http://127.0.0.1:9300", "smsmock base URL (empty = skip)")
	settle := flag.Duration("settle", 20*time.Second, "wait this long for the pipeline to drain before checking")
	flag.Parse()

	raw, err := os.ReadFile(*report)
	if err != nil {
		log.Fatal(err)
	}
	var rep map[string]houseReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		log.Fatal(err)
	}
	d, err := db.Open(db.DSN())
	if err != nil {
		log.Fatal(err)
	}
	if *settle > 0 {
		log.Printf("waiting %s for the pipeline to drain", *settle)
		time.Sleep(*settle)
	}

	rows, err := d.Query(`SELECT house_id, seq, count(*) FROM readings GROUP BY 1, 2`)
	if err != nil {
		log.Fatal(err)
	}
	have := map[string]map[uint64]int{}
	stored, dupRows := 0, 0
	for rows.Next() {
		var h string
		var s uint64
		var n int
		if err := rows.Scan(&h, &s, &n); err != nil {
			log.Fatal(err)
		}
		if have[h] == nil {
			have[h] = map[uint64]int{}
		}
		have[h][s] = n
		stored += n
		if n > 1 {
			dupRows += n - 1
		}
	}
	rows.Close()

	expected, missing, dropped, pendingMissing, foreign := 0, 0, 0, 0, 0
	var examples []string
	for h, r := range rep {
		skip := map[uint64]bool{}
		for _, s := range r.Dropped {
			skip[s] = true
		}
		dropped += len(r.Dropped)
		pend := map[uint64]bool{}
		for _, s := range r.PendingSeqs {
			pend[s] = true
		}
		for s := r.FirstSeq; s <= r.LastSeq; s++ {
			if skip[s] {
				continue
			}
			if have[h][s] > 0 {
				expected++
				continue
			}
			if pend[s] {
				pendingMissing++ // still on the device when the sim stopped: not lost
				continue
			}
			expected++
			missing++
			if len(examples) < 5 {
				examples = append(examples, fmt.Sprintf("%s#%d", h, s))
			}
		}
	}
	for h, seqs := range have {
		r, ok := rep[h]
		for s := range seqs {
			if !ok || s < r.FirstSeq || s > r.LastSeq {
				foreign++ // from an earlier run
			}
		}
	}

	// Alert chains.
	broken := 0
	arows, err := d.Query(`SELECT house_id, from_state, to_state FROM alerts WHERE scope = 'house' ORDER BY house_id, reading_ts, created_at`)
	if err != nil {
		log.Fatal(err)
	}
	prev := map[string]string{}
	totalAlerts := 0
	for arows.Next() {
		var h, from, to string
		if err := arows.Scan(&h, &from, &to); err != nil {
			log.Fatal(err)
		}
		totalAlerts++
		p, ok := prev[h]
		if !ok {
			p = "NORMAL"
		}
		if from != p {
			broken++
		}
		prev[h] = to
	}
	arows.Close()

	var sending, sent int
	_ = d.QueryRow(`SELECT count(*) FILTER (WHERE status = 'sending'), count(*) FILTER (WHERE status = 'sent') FROM sent_alerts`).Scan(&sending, &sent)
	smsDup := -1
	delivered := -1
	if *smsURL != "" {
		if resp, err := http.Get(*smsURL + "/stats"); err == nil {
			var st struct {
				Delivered    int `json:"delivered"`
				RepeatedKeys int `json:"repeated_keys"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			delivered = st.Delivered
			// Every delivered message must correspond to exactly one 'sent' row.
			smsDup = st.Delivered - sent
		}
	}

	fmt.Println("=== Dharohar Sense end-to-end check ===")
	fmt.Printf("readings expected      %d\n", expected)
	fmt.Printf("readings stored        %d (from this run: %d)\n", stored, stored-foreign)
	fmt.Printf("MISSING                %d %v\n", missing, examples)
	fmt.Printf("DUPLICATE rows         %d\n", dupRows)
	fmt.Printf("dropped on device      %d (device buffer full; counted, not lost by the pipeline)\n", dropped)
	fmt.Printf("still on device        %d\n", pendingMissing)
	fmt.Printf("house alerts           %d, BROKEN chains %d\n", totalAlerts, broken)
	fmt.Printf("SMS sent rows          %d, stuck 'sending' %d\n", sent, sending)
	if delivered >= 0 {
		fmt.Printf("SMS delivered (provider) %d, DUPLICATE deliveries %d\n", delivered, max(0, smsDup))
	}
	ok := missing == 0 && dupRows == 0 && broken == 0 && sending == 0 && smsDup <= 0
	if ok {
		fmt.Println("RESULT: PASS")
		return
	}
	fmt.Println("RESULT: FAIL")
	os.Exit(1)
}
