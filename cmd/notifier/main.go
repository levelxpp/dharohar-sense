// Command notifier turns alerts into SMS.
//
// Exactly-once delivery is built from three pieces:
//
//  1. The alerts topic is read at-least-once (offsets committed after processing).
//  2. Each (alert_id, recipient) gets one row in sent_alerts. It is written as
//     'sending' BEFORE the provider is called and 'sent' after. A replayed alert finds
//     the row and is skipped.
//  3. A row stuck in 'sending' means we crashed (or the response was lost) between the
//     provider call and the update. If the provider supports lookup by idempotency
//     key, we ask it; otherwise we must choose: a DANGER alert is re-sent (a duplicate
//     SMS is better than a missed evacuation warning), anything else is not.
//
// Storm control: a recipient gets at most one non-DANGER SMS of each kind (WARNING,
// WARNING_EXPECTED, ...) per --min-gap, so an escalation is never held back. Officers
// get one village message, not one per house.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/alerting"
	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/db"
	"github.com/levelxpp/dharohar-sense/internal/kestrel"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/sms"
)

var (
	sentC       = metrics.NewCounter("notifier_sent_total", "SMS accepted by the provider")
	skippedC    = metrics.NewCounter("notifier_already_sent_total", "alerts skipped because they were already handled")
	suppressedC = metrics.NewCounter("notifier_suppressed_total", "SMS held back by rate limiting")
	recoveredC  = metrics.NewCounter("notifier_recovered_total", "'sending' rows resolved by provider lookup")
	deadC       = metrics.NewCounter("notifier_dead_total", "SMS that failed after all retries")
	retriesC    = metrics.NewCounter("notifier_retries_total", "provider retries")
	pipeLat     = metrics.NewHistogram("notifier_alert_latency_seconds", "reading received by gateway -> SMS accepted by provider", metrics.LatencyBuckets)
	e2eLat      = metrics.NewHistogram("notifier_end_to_end_seconds", "reading taken on device -> SMS accepted (includes device offline time)", metrics.LatencyBuckets)
)

type recipient struct {
	phone, lang, place string
}

type notifier struct {
	d        *sql.DB
	prov     sms.Provider
	minGap   time.Duration
	officers map[string]string
	engineer string

	mu       sync.Mutex
	houses   map[string]recipient
	lastSent map[string]time.Time
}

func main() {
	kaddr := flag.String("kestrel", cli.Env("KESTREL_ADDR", "127.0.0.1:9092"), "Kestrel leader")
	provider := flag.String("provider", cli.Env("SMS_PROVIDER", "mock"), "mock | twilio")
	mockURL := flag.String("mock-url", cli.Env("SMSMOCK_URL", "http://127.0.0.1:9300"), "smsmock base URL")
	officers := flag.String("officers", cli.Env("OFFICERS", "MAJ=+918000000001,DHE=+918000000002,LKP=+918000000003,MRG=+918000000004"), "district=phone list")
	engineer := flag.String("field-engineer", cli.Env("FIELD_ENGINEER", "+918000000099"), "phone for sensor alerts")
	minGap := flag.Duration("min-gap", 10*time.Minute, "min time between non-DANGER SMS to one recipient")
	workers := flag.Int("workers", 32, "concurrent provider calls")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9104"), "metrics address")
	flag.Parse()
	metrics.Serve(*metricsAddr)
	ctx := cli.SignalContext()

	var prov sms.Provider = sms.Mock{BaseURL: *mockURL}
	if *provider == "twilio" {
		t := sms.Twilio{AccountSID: os_("TWILIO_ACCOUNT_SID"), AuthToken: os_("TWILIO_AUTH_TOKEN"), From: os_("TWILIO_FROM")}
		if t.AccountSID == "" || t.AuthToken == "" || t.From == "" {
			log.Fatal("twilio: set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN and TWILIO_FROM")
		}
		prov = t
	}
	d, err := db.Open(db.DSN())
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Migrate(d); err != nil {
		log.Fatal(err)
	}
	n := &notifier{d: d, prov: prov, minGap: *minGap, officers: map[string]string{}, engineer: *engineer,
		houses: map[string]recipient{}, lastSent: map[string]time.Time{}}
	for _, kv := range strings.Split(*officers, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			n.officers[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}

	kc := kestrel.New(*kaddr)
	if err := cli.EnsureTopics(ctx, kc, 12, 3); err != nil {
		return
	}
	parts, err := cli.Partitions(ctx, "all", kc, cli.TopicAlerts)
	if err != nil {
		return
	}
	cons := &kestrel.Consumer{C: kc, Group: "notifier", Topic: cli.TopicAlerts, Partitions: parts}
	if err := cons.Start(ctx); err != nil {
		return
	}
	log.Printf("notifier: provider=%s, %d workers", *provider, *workers)
	sem := make(chan struct{}, *workers)
	for ctx.Err() == nil {
		batches, err := cons.Poll(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("poll: %v", err)
				time.Sleep(time.Second)
			}
			continue
		}
		var wg sync.WaitGroup
		for _, b := range batches {
			for _, rec := range b.Records {
				var a alerting.Alert
				if err := json.Unmarshal(rec.Value, &a); err != nil {
					log.Printf("bad alert at offset %d: %v", rec.Offset, err)
					continue
				}
				for _, to := range n.recipients(ctx, &a) {
					wg.Add(1)
					sem <- struct{}{}
					go func(a alerting.Alert, to recipient) {
						defer func() { <-sem; wg.Done() }()
						n.deliver(ctx, &a, to)
					}(a, to)
				}
			}
		}
		wg.Wait()
		if ctx.Err() != nil {
			return // unfinished alerts are re-read and resolved by the sent_alerts rows
		}
		for {
			if err := cons.Commit(batches); err != nil {
				log.Printf("commit: %v", err)
				time.Sleep(time.Second)
				continue
			}
			break
		}
	}
}

func os_(k string) string { return cli.Env(k, "") }

// recipients decides who hears about an alert.
func (n *notifier) recipients(ctx context.Context, a *alerting.Alert) []recipient {
	switch a.Scope {
	case "house":
		notify := a.To == "WARNING" || a.To == "DANGER" ||
			(a.To == "NORMAL" && (a.From == "WARNING" || a.From == "DANGER"))
		if !notify {
			return nil // WATCH is shown on the dashboard only
		}
		if h, ok := n.house(ctx, a.HouseID); ok {
			return []recipient{h}
		}
	case "forecast":
		if h, ok := n.house(ctx, a.HouseID); ok {
			return []recipient{h}
		}
	case "village":
		if p := n.officers[a.District]; p != "" {
			return []recipient{{phone: p, lang: "en", place: a.Village}}
		}
	case "sensor":
		if a.To == "OFFLINE" {
			return []recipient{{phone: n.engineer, lang: "en", place: a.HouseID}}
		}
	}
	return nil
}

func (n *notifier) house(ctx context.Context, id string) (recipient, bool) {
	n.mu.Lock()
	h, ok := n.houses[id]
	n.mu.Unlock()
	if ok {
		return h, true
	}
	err := n.d.QueryRowContext(ctx, `SELECT phone_e164, lang FROM houses WHERE id = $1`, id).Scan(&h.phone, &h.lang)
	if err != nil {
		if err != sql.ErrNoRows {
			log.Printf("house %s: %v", id, err)
		}
		return h, false
	}
	h.place = id
	n.mu.Lock()
	n.houses[id] = h
	n.mu.Unlock()
	return h, true
}

// rateLimited reports whether `to` got a non-DANGER SMS too recently. If not, it
// reserves the slot (under the lock, so concurrent alerts to one person cannot all
// pass). The last send time falls back to the database, so the limit survives restarts.
func (n *notifier) rateLimited(ctx context.Context, a *alerting.Alert, to string) bool {
	if a.To == "DANGER" {
		n.markSent(to)
		return false
	}
	n.mu.Lock()
	_, known := n.lastSent[to]
	n.mu.Unlock()
	if !known {
		var t sql.NullTime
		phone, state, _ := strings.Cut(to, "|")
		_ = n.d.QueryRowContext(ctx, `SELECT max(s.sent_at) FROM sent_alerts s JOIN alerts a USING (alert_id)
			WHERE s.recipient = $1 AND a.to_state = $2 AND s.status = 'sent'`, phone, state).Scan(&t)
		n.mu.Lock()
		if _, ok := n.lastSent[to]; !ok {
			n.lastSent[to] = t.Time
		}
		n.mu.Unlock()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	last := n.lastSent[to]
	if !last.IsZero() && time.Since(last) < n.minGap {
		return true
	}
	n.lastSent[to] = time.Now()
	return false
}

func (n *notifier) markSent(to string) {
	n.mu.Lock()
	n.lastSent[to] = time.Now()
	n.mu.Unlock()
}

func (n *notifier) deliver(ctx context.Context, a *alerting.Alert, to recipient) {
	key := a.ID + "|" + to.phone
	body := sms.Body(to.lang, a.Scope, a.To, to.place, a.LevelCM, a.Reason)

	// Step 1: claim the (alert, recipient) pair.
	res, err := n.d.ExecContext(ctx, `INSERT INTO sent_alerts (alert_id, recipient, status, body) VALUES ($1, $2, 'sending', $3)
		ON CONFLICT DO NOTHING`, a.ID, to.phone, body)
	if err != nil {
		log.Printf("claim %s: %v", key, err)
		return // not committed: the batch is re-read
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		var status string
		_ = n.d.QueryRowContext(ctx, `SELECT status FROM sent_alerts WHERE alert_id = $1 AND recipient = $2`, a.ID, to.phone).Scan(&status)
		if status != "sending" {
			skippedC.Inc()
			return
		}
		// Step 3: we crashed (or lost the response) mid-send last time.
		id, found, err := n.prov.Lookup(ctx, key)
		switch {
		case err == nil && found:
			n.finish(ctx, a, to, id, nil)
			recoveredC.Inc()
			return
		case err == nil && !found:
			// definitely not sent: fall through and send
		case errors.Is(err, sms.ErrNoLookup) && a.To != "DANGER":
			_, _ = n.d.ExecContext(ctx, `UPDATE sent_alerts SET status = 'unknown' WHERE alert_id = $1 AND recipient = $2`, a.ID, to.phone)
			return
		case errors.Is(err, sms.ErrNoLookup):
			// DANGER without lookup: resend; a duplicate beats a missed warning
		default:
			log.Printf("lookup %s: %v", key, err)
			return
		}
	} else if n.rateLimited(ctx, a, to.phone+"|"+a.To) {
		_, _ = n.d.ExecContext(ctx, `UPDATE sent_alerts SET status = 'suppressed' WHERE alert_id = $1 AND recipient = $2`, a.ID, to.phone)
		suppressedC.Inc()
		return
	}

	// Step 2: send with retries.
	delay := 500 * time.Millisecond
	var lastErr error
	for attempt := 1; attempt <= 6; attempt++ {
		_, _ = n.d.ExecContext(ctx, `UPDATE sent_alerts SET attempts = $3 WHERE alert_id = $1 AND recipient = $2`, a.ID, to.phone, attempt)
		id, err := n.prov.Send(ctx, key, to.phone, body)
		if err == nil {
			n.finish(ctx, a, to, id, nil)
			return
		}
		lastErr = err
		var perm sms.Permanent
		if errors.As(err, &perm) || ctx.Err() != nil {
			break
		}
		// A lost response may mean it WAS delivered: check before sending again.
		if id, found, lerr := n.prov.Lookup(ctx, key); lerr == nil && found {
			n.finish(ctx, a, to, id, nil)
			recoveredC.Inc()
			return
		}
		retriesC.Inc()
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay *= 2
	}
	if ctx.Err() == nil {
		n.finish(ctx, a, to, "", lastErr)
	}
}

func (n *notifier) finish(ctx context.Context, a *alerting.Alert, to recipient, msgID string, sendErr error) {
	if sendErr != nil {
		deadC.Inc()
		_, _ = n.d.ExecContext(ctx, `UPDATE sent_alerts SET status = 'dead', last_error = $3 WHERE alert_id = $1 AND recipient = $2`,
			a.ID, to.phone, sendErr.Error())
		log.Printf("SMS to %s for %s failed: %v", to.phone, a.ID, sendErr)
		return
	}
	now := time.Now()
	_, err := n.d.ExecContext(ctx, `UPDATE sent_alerts SET status = 'sent', provider_msg_id = $3, sent_at = $4 WHERE alert_id = $1 AND recipient = $2`,
		a.ID, to.phone, msgID, now)
	if err != nil {
		log.Printf("record sent %s: %v", a.ID, err)
	}
	sentC.Inc()
	pipeLat.Observe(now.Sub(a.ReceivedAt).Seconds())
	e2eLat.Observe(now.Sub(a.ReadingTS).Seconds())
}
