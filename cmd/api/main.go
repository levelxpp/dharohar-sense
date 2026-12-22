// Command api serves the dashboard, the JSON API, the live alert stream and the
// public Resilience Passport pages.
package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"

	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/db"
	"github.com/levelxpp/dharohar-sense/internal/kestrel"
	"github.com/levelxpp/dharohar-sense/internal/passport"
)

//go:embed web
var webFS embed.FS

type server struct {
	d       *sql.DB
	kc      *kestrel.Client
	token   string
	hub     *hub
	pubBase string
}

func main() {
	listen := flag.String("listen", cli.Env("API_LISTEN", ":8080"), "listen address")
	kaddr := flag.String("kestrel", cli.Env("KESTREL_ADDR", "127.0.0.1:9092"), "Kestrel (for pipeline stats)")
	token := flag.String("field-token", cli.Env("FIELD_TOKEN", ""), "bearer token for writing passport entries")
	pub := flag.String("public-url", cli.Env("PUBLIC_URL", "http://localhost:8080"), "base URL printed in QR codes")
	flag.Parse()
	if *token == "" {
		*token = "dev-field-token"
		log.Printf("WARNING: FIELD_TOKEN not set, using %q (development only)", *token)
	}
	d, err := db.Open(db.DSN())
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Migrate(d); err != nil {
		log.Fatal(err)
	}
	s := &server{d: d, kc: kestrel.New(*kaddr), token: *token, hub: newHub(), pubBase: strings.TrimRight(*pub, "/")}
	go s.listen(db.DSN())

	static, _ := fs.Sub(webFS, "web")
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/overview", s.overview)
	mux.HandleFunc("GET /api/villages/{id}/houses", s.villageHouses)
	mux.HandleFunc("GET /api/houses/{id}", s.house)
	mux.HandleFunc("GET /api/alerts", s.alerts)
	mux.HandleFunc("GET /api/stream", s.stream)
	mux.HandleFunc("GET /api/energy", s.energy)
	mux.HandleFunc("GET /api/pipeline", s.pipeline)
	mux.HandleFunc("GET /api/passport/{id}", s.passportGet)
	mux.HandleFunc("POST /api/passport/{id}", s.passportAppend)
	mux.HandleFunc("GET /api/anchors", s.anchors)
	mux.HandleFunc("POST /api/anchors", s.anchorNow)
	mux.HandleFunc("GET /p/{id}", s.publicPassport)
	log.Printf("api on %s", *listen)
	log.Fatal(http.ListenAndServe(*listen, logRequests(mux)))
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

// ---------- overview ----------

type villageOut struct {
	ID       string         `json:"id"`
	Name     string         `json:"name"`
	District string         `json:"district"`
	Lat      float64        `json:"lat"`
	Lng      float64        `json:"lng"`
	Houses   int            `json:"houses"`
	Counts   map[string]int `json:"counts"`
	Offline  int            `json:"offline"`
	State    string         `json:"state"` // village rule state
	Worst    string         `json:"worst"` // worst house state
}

var rank = map[string]int{"NORMAL": 0, "WATCH": 1, "WARNING": 2, "DANGER": 3}

func (s *server) overview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := s.d.QueryContext(ctx, `SELECT village, min(village_name), min(district), avg(lat), avg(lng), count(*) FROM houses GROUP BY village ORDER BY village`)
	if err != nil {
		fail(w, 500, err)
		return
	}
	vs := map[string]*villageOut{}
	var order []string
	for rows.Next() {
		v := &villageOut{Counts: map[string]int{"NORMAL": 0, "WATCH": 0, "WARNING": 0, "DANGER": 0}, State: "NORMAL", Worst: "NORMAL"}
		if err := rows.Scan(&v.ID, &v.Name, &v.District, &v.Lat, &v.Lng, &v.Houses); err != nil {
			fail(w, 500, err)
			return
		}
		v.Counts["NORMAL"] = v.Houses
		vs[v.ID] = v
		order = append(order, v.ID)
	}
	rows.Close()
	// Current house state = the newest house-scope alert for that house.
	rows, err = s.d.QueryContext(ctx, `SELECT village, to_state, count(*) FROM (
		SELECT DISTINCT ON (house_id) house_id, village, to_state FROM alerts WHERE scope = 'house' ORDER BY house_id, created_at DESC, alert_id) x
		GROUP BY 1, 2`)
	if err != nil {
		fail(w, 500, err)
		return
	}
	for rows.Next() {
		var vid, st string
		var n int
		if rows.Scan(&vid, &st, &n) == nil && vs[vid] != nil {
			v := vs[vid]
			v.Counts[st] += n
			v.Counts["NORMAL"] -= n
			if rank[st] > rank[v.Worst] && n > 0 {
				v.Worst = st
			}
		}
	}
	rows.Close()
	rows, err = s.d.QueryContext(ctx, `SELECT village, count(*) FILTER (WHERE to_state = 'OFFLINE') FROM (
		SELECT DISTINCT ON (house_id) house_id, village, to_state FROM alerts WHERE scope = 'sensor' ORDER BY house_id, created_at DESC) x GROUP BY 1`)
	if err == nil {
		for rows.Next() {
			var vid string
			var n int
			if rows.Scan(&vid, &n) == nil && vs[vid] != nil {
				vs[vid].Offline = n
			}
		}
		rows.Close()
	}
	rows, err = s.d.QueryContext(ctx, `SELECT DISTINCT ON (village) village, to_state FROM alerts WHERE scope = 'village' ORDER BY village, created_at DESC`)
	if err == nil {
		for rows.Next() {
			var vid, st string
			if rows.Scan(&vid, &st) == nil && vs[vid] != nil {
				vs[vid].State = st
			}
		}
		rows.Close()
	}
	out := make([]*villageOut, 0, len(order))
	tot := map[string]int{}
	for _, id := range order {
		v := vs[id]
		out = append(out, v)
		for k, n := range v.Counts {
			tot[k] += n
		}
		tot["houses"] += v.Houses
		tot["offline"] += v.Offline
		if v.State == "DANGER" {
			tot["villages_in_danger"]++
		}
	}
	writeJSON(w, map[string]any{"villages": out, "totals": tot, "at": time.Now().UTC()})
}

func (s *server) villageHouses(w http.ResponseWriter, r *http.Request) {
	rows, err := s.d.QueryContext(r.Context(), `
SELECT h.id, h.design, h.lat, h.lng, h.plinth_cm, coalesce(st.to_state, 'NORMAL'), rd.water_level_cm, rd.ts
FROM houses h
LEFT JOIN LATERAL (SELECT to_state FROM alerts a WHERE a.house_id = h.id AND a.scope = 'house' ORDER BY created_at DESC, alert_id LIMIT 1) st ON true
LEFT JOIN LATERAL (SELECT water_level_cm, ts FROM readings x WHERE x.house_id = h.id ORDER BY ts DESC LIMIT 1) rd ON true
WHERE h.village = $1 ORDER BY h.id`, r.PathValue("id"))
	if err != nil {
		fail(w, 500, err)
		return
	}
	defer rows.Close()
	type hOut struct {
		ID     string     `json:"id"`
		Design string     `json:"design"`
		Lat    float64    `json:"lat"`
		Lng    float64    `json:"lng"`
		Plinth float64    `json:"plinth_cm"`
		State  string     `json:"state"`
		Water  *float64   `json:"water_cm"`
		TS     *time.Time `json:"ts"`
	}
	var out []hOut
	for rows.Next() {
		var h hOut
		if err := rows.Scan(&h.ID, &h.Design, &h.Lat, &h.Lng, &h.Plinth, &h.State, &h.Water, &h.TS); err != nil {
			fail(w, 500, err)
			return
		}
		out = append(out, h)
	}
	writeJSON(w, out)
}

func (s *server) house(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours <= 0 || hours > 72 {
		hours = 6
	}
	var info struct {
		ID, Village, VillageName, District, Design string
		Plinth                                     float64
		Control                                    bool
	}
	err := s.d.QueryRowContext(ctx, `SELECT id, village, village_name, district, design, plinth_cm, is_control FROM houses WHERE id = $1`, id).
		Scan(&info.ID, &info.Village, &info.VillageName, &info.District, &info.Design, &info.Plinth, &info.Control)
	if err == sql.ErrNoRows {
		fail(w, 404, fmt.Errorf("no house %s", id))
		return
	} else if err != nil {
		fail(w, 500, err)
		return
	}
	// Raw readings for short windows, 5-minute buckets beyond that.
	type pt struct {
		T      time.Time `json:"t"`
		Water  float64   `json:"water"`
		Indoor float64   `json:"indoor"`
		Out    float64   `json:"outdoor"`
		Power  float64   `json:"power"`
	}
	var series []pt
	q := `SELECT ts, water_level_cm, indoor_temp_c, outdoor_temp_c, power_w FROM readings WHERE house_id = $1 AND ts > now() - make_interval(hours => $2) ORDER BY ts`
	if hours > 6 {
		q = `SELECT bucket, water_max, indoor_avg, outdoor_avg, power_avg FROM readings_5min WHERE house_id = $1 AND bucket > now() - make_interval(hours => $2) ORDER BY bucket`
	}
	rows, err := s.d.QueryContext(ctx, q, id, hours)
	if err != nil {
		fail(w, 500, err)
		return
	}
	for rows.Next() {
		var p pt
		if rows.Scan(&p.T, &p.Water, &p.Indoor, &p.Out, &p.Power) == nil {
			series = append(series, p)
		}
	}
	rows.Close()
	al, err := s.queryAlerts(ctx, `WHERE house_id = $1`, 50, id)
	if err != nil {
		fail(w, 500, err)
		return
	}
	entries, err := s.passportEntries(ctx, id)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, map[string]any{"house": info, "series": series, "alerts": al,
		"passport": entries, "verify": passport.Verify(entries), "public_url": s.pubBase + "/p/" + id})
}

// ---------- alerts ----------

type alertOut struct {
	ID         string    `json:"alert_id"`
	Scope      string    `json:"scope"`
	HouseID    *string   `json:"house_id"`
	Village    string    `json:"village"`
	District   string    `json:"district"`
	From       string    `json:"from_state"`
	To         string    `json:"to_state"`
	Reason     string    `json:"reason"`
	Level      *float64  `json:"level_cm"`
	ReadingTS  time.Time `json:"reading_ts"`
	ReceivedAt time.Time `json:"received_at"`
	CreatedAt  time.Time `json:"created_at"`
	SMS        []string  `json:"sms"`
}

func (s *server) queryAlerts(ctx context.Context, where string, limit int, args ...any) ([]alertOut, error) {
	args = append(args, limit)
	rows, err := s.d.QueryContext(ctx, `SELECT a.alert_id, scope, house_id, village, district, from_state, to_state, reason, level_cm,
		reading_ts, received_at, a.created_at,
		coalesce((SELECT array_agg(status || ':' || recipient) FROM sent_alerts s WHERE s.alert_id = a.alert_id), '{}')
		FROM alerts a `+where+fmt.Sprintf(` ORDER BY a.created_at DESC LIMIT $%d`, len(args)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []alertOut{}
	for rows.Next() {
		var a alertOut
		if err := rows.Scan(&a.ID, &a.Scope, &a.HouseID, &a.Village, &a.District, &a.From, &a.To, &a.Reason, &a.Level,
			&a.ReadingTS, &a.ReceivedAt, &a.CreatedAt, pq.Array(&a.SMS)); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *server) alerts(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	where, args := "", []any{}
	if sc := r.URL.Query().Get("scope"); sc != "" {
		where, args = "WHERE scope = $1", append(args, sc)
	}
	out, err := s.queryAlerts(r.Context(), where, limit, args...)
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, out)
}

// hub fans alert ids out to SSE clients.
type hub struct {
	mu   sync.Mutex
	subs map[chan string]struct{}
}

func newHub() *hub { return &hub{subs: map[chan string]struct{}{}} }

func (h *hub) add() chan string {
	ch := make(chan string, 256)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}
func (h *hub) remove(ch chan string) {
	h.mu.Lock()
	delete(h.subs, ch)
	h.mu.Unlock()
}
func (h *hub) publish(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- id:
		default: // slow client: drop; it refetches the list on reconnect
		}
	}
}

// listen relays Postgres NOTIFY dharohar_alerts to the hub.
func (s *server) listen(dsn string) {
	l := pq.NewListener(dsn, time.Second, time.Minute, func(ev pq.ListenerEventType, err error) {
		if err != nil {
			log.Printf("listener: %v", err)
		}
	})
	if err := l.Listen("dharohar_alerts"); err != nil {
		log.Printf("listen: %v", err)
		return
	}
	for {
		select {
		case n := <-l.Notify:
			if n != nil {
				s.hub.publish(n.Extra)
			}
		case <-time.After(90 * time.Second):
			_ = l.Ping()
		}
	}
}

func (s *server) stream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		fail(w, 500, fmt.Errorf("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	ch := s.hub.add()
	defer s.hub.remove(ch)
	fmt.Fprint(w, ": connected\n\n")
	fl.Flush()
	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			fl.Flush()
		case id := <-ch:
			// Batch whatever else arrived, then send the rows.
			ids := []string{id}
		more:
			for len(ids) < 200 {
				select {
				case x := <-ch:
					ids = append(ids, x)
				default:
					break more
				}
			}
			al, err := s.queryAlerts(r.Context(), `WHERE a.alert_id = ANY($1)`, len(ids), pq.Array(ids))
			if err != nil {
				continue
			}
			b, _ := json.Marshal(al)
			fmt.Fprintf(w, "event: alerts\ndata: %s\n\n", b)
			fl.Flush()
		}
	}
}

// ---------- CSR energy comparison ----------

func (s *server) energy(w http.ResponseWriter, r *http.Request) {
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours <= 0 || hours > 168 {
		hours = 1
	}
	rows, err := s.d.QueryContext(r.Context(), `
SELECT h.design, count(DISTINCT h.id), avg(r.power_w), avg(r.indoor_temp_c), avg(r.outdoor_temp_c), count(*)
FROM readings r JOIN houses h ON h.id = r.house_id
WHERE r.ts > now() - make_interval(hours => $1)
GROUP BY h.design`, hours)
	if err != nil {
		fail(w, 500, err)
		return
	}
	defer rows.Close()
	type grp struct {
		Design   string  `json:"design"`
		Houses   int     `json:"houses"`
		PowerW   float64 `json:"avg_power_w"`
		IndoorC  float64 `json:"avg_indoor_c"`
		OutdoorC float64 `json:"avg_outdoor_c"`
		Readings int     `json:"readings"`
	}
	var out []grp
	for rows.Next() {
		var g grp
		if rows.Scan(&g.Design, &g.Houses, &g.PowerW, &g.IndoorC, &g.OutdoorC, &g.Readings) == nil {
			out = append(out, g)
		}
	}
	res := map[string]any{"hours": hours, "groups": out}
	var dfh, ctrl *grp
	for i := range out {
		switch out[i].Design {
		case "DFH-1":
			dfh = &out[i]
		case "CTRL":
			ctrl = &out[i]
		}
	}
	if dfh != nil && ctrl != nil && ctrl.PowerW > 0 {
		res["power_saving_pct"] = 100 * (1 - dfh.PowerW/ctrl.PowerW)
		res["indoor_cooler_c"] = ctrl.IndoorC - dfh.IndoorC
		// A year of savings at the measured difference, per house.
		res["kwh_saved_per_house_year"] = (ctrl.PowerW - dfh.PowerW) * 24 * 365 / 1000
	}
	writeJSON(w, res)
}

// ---------- pipeline ----------

func (s *server) pipeline(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := map[string]any{}
	type topicStat struct {
		HighWatermark uint64            `json:"high_watermark"`
		Lag           map[string]uint64 `json:"lag"`
	}
	groups := map[string][]string{"telemetry": {"ingest", "alerting"}, "alerts": {"notifier"}}
	md, err := s.kc.Metadata()
	if err != nil {
		out["kestrel_error"] = err.Error()
	} else {
		topics := map[string]topicStat{}
		for topic, gs := range groups {
			n := md[topic]
			ts := topicStat{Lag: map[string]uint64{}}
			for p := uint32(0); p < n; p++ {
				o, err := s.kc.ListOffsets(topic, p)
				if err != nil {
					continue
				}
				ts.HighWatermark += o.HighWatermark
				for _, g := range gs {
					off, found, err := s.kc.FetchOffset(g, topic, p)
					if err != nil || !found {
						off = o.LogStart
					}
					if o.HighWatermark > off {
						ts.Lag[g] += o.HighWatermark - off
					}
				}
			}
			topics[topic] = ts
		}
		out["kestrel"] = topics
	}
	var perMin, total, rejected, houses int64
	_ = s.d.QueryRowContext(ctx, `SELECT count(*) FROM readings WHERE ts > now() - interval '1 minute'`).Scan(&perMin)
	_ = s.d.QueryRowContext(ctx, `SELECT coalesce((SELECT reltuples::bigint FROM pg_class WHERE relname = 'readings'), 0)`).Scan(&total)
	_ = s.d.QueryRowContext(ctx, `SELECT count(*) FROM rejected_readings`).Scan(&rejected)
	_ = s.d.QueryRowContext(ctx, `SELECT count(*) FROM houses`).Scan(&houses)
	sms := map[string]int{}
	rows, err := s.d.QueryContext(ctx, `SELECT status, count(*) FROM sent_alerts GROUP BY 1`)
	if err == nil {
		for rows.Next() {
			var st string
			var n int
			if rows.Scan(&st, &n) == nil {
				sms[st] = n
			}
		}
		rows.Close()
	}
	var p50, p99 sql.NullFloat64
	_ = s.d.QueryRowContext(ctx, `SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY lat), percentile_cont(0.99) WITHIN GROUP (ORDER BY lat)
		FROM (SELECT extract(epoch FROM s.sent_at - a.received_at) AS lat FROM sent_alerts s JOIN alerts a USING (alert_id)
		      WHERE s.status = 'sent' AND s.sent_at > now() - interval '24 hours') x`).Scan(&p50, &p99)
	out["readings_last_minute"] = perMin
	out["readings_total_estimate"] = total
	out["rejected"] = rejected
	out["houses"] = houses
	out["sms"] = sms
	out["alert_to_sms_p50_s"] = p50.Float64
	out["alert_to_sms_p99_s"] = p99.Float64
	writeJSON(w, out)
}

// ---------- passport ----------

func (s *server) passportEntries(ctx context.Context, id string) ([]passport.Entry, error) {
	rows, err := s.d.QueryContext(ctx, `SELECT house_id, idx, kind, body::text, created_at, prev_hash, hash FROM passport_entries WHERE house_id = $1 ORDER BY idx`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []passport.Entry{}
	for rows.Next() {
		var e passport.Entry
		var body string
		if err := rows.Scan(&e.HouseID, &e.Idx, &e.Kind, &body, &e.CreatedAt, &e.PrevHash, &e.Hash); err != nil {
			return nil, err
		}
		e.Body = json.RawMessage(body)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *server) passportGet(w http.ResponseWriter, r *http.Request) {
	entries, err := s.passportEntries(r.Context(), r.PathValue("id"))
	if err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, map[string]any{"entries": entries, "verify": passport.Verify(entries)})
}

func (s *server) authorized(r *http.Request) bool {
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1
}

func (s *server) passportAppend(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		fail(w, 401, fmt.Errorf("field token required"))
		return
	}
	id := r.PathValue("id")
	var in struct {
		Kind string          `json:"kind"`
		Body json.RawMessage `json:"body"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&in); err != nil {
		fail(w, 400, err)
		return
	}
	ctx := r.Context()
	tx, err := s.d.BeginTx(ctx, nil)
	if err != nil {
		fail(w, 500, err)
		return
	}
	defer tx.Rollback()
	// Serialise writers per house so two field engineers cannot fork the chain.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, id); err != nil {
		fail(w, 500, err)
		return
	}
	var exists bool
	_ = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM houses WHERE id = $1)`, id).Scan(&exists)
	if !exists {
		fail(w, 404, fmt.Errorf("no house %s", id))
		return
	}
	var prev *passport.Entry
	var p passport.Entry
	var body string
	err = tx.QueryRowContext(ctx, `SELECT house_id, idx, kind, body::text, created_at, prev_hash, hash FROM passport_entries
		WHERE house_id = $1 ORDER BY idx DESC LIMIT 1`, id).Scan(&p.HouseID, &p.Idx, &p.Kind, &body, &p.CreatedAt, &p.PrevHash, &p.Hash)
	if err == nil {
		p.Body = json.RawMessage(body)
		prev = &p
	} else if err != sql.ErrNoRows {
		fail(w, 500, err)
		return
	}
	e, err := passport.Next(id, prev, in.Kind, in.Body, time.Now())
	if err != nil {
		fail(w, 400, err)
		return
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO passport_entries (house_id, idx, kind, body, created_at, prev_hash, hash) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		e.HouseID, e.Idx, e.Kind, string(e.Body), e.CreatedAt, e.PrevHash, e.Hash); err != nil {
		fail(w, 500, err)
		return
	}
	if err := tx.Commit(); err != nil {
		fail(w, 500, err)
		return
	}
	w.WriteHeader(201)
	writeJSON(w, e)
}

func (s *server) anchors(w http.ResponseWriter, r *http.Request) {
	rows, err := s.d.QueryContext(r.Context(), `SELECT day, root, leaves, created_at FROM passport_anchors ORDER BY day DESC LIMIT 60`)
	if err != nil {
		fail(w, 500, err)
		return
	}
	defer rows.Close()
	type a struct {
		Day     string    `json:"day"`
		Root    string    `json:"root"`
		Leaves  int       `json:"leaves"`
		Created time.Time `json:"created_at"`
	}
	out := []a{}
	for rows.Next() {
		var x a
		var day time.Time
		if rows.Scan(&day, &x.Root, &x.Leaves, &x.Created) == nil {
			x.Day = day.Format("2006-01-02")
			out = append(out, x)
		}
	}
	writeJSON(w, out)
}

// anchorNow computes today's Merkle root over every house's latest passport hash.
// Publishing the root somewhere public (a git commit, a tweet, a newspaper) is what
// makes it binding; see scripts/anchor.sh.
func (s *server) anchorNow(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		fail(w, 401, fmt.Errorf("field token required"))
		return
	}
	rows, err := s.d.QueryContext(r.Context(), `SELECT DISTINCT ON (house_id) house_id, hash FROM passport_entries ORDER BY house_id, idx DESC`)
	if err != nil {
		fail(w, 500, err)
		return
	}
	heads := map[string]string{}
	for rows.Next() {
		var h, x string
		if rows.Scan(&h, &x) == nil {
			heads[h] = x
		}
	}
	rows.Close()
	root := passport.MerkleRoot(heads)
	day := time.Now().UTC().Format("2006-01-02")
	if _, err := s.d.ExecContext(r.Context(), `INSERT INTO passport_anchors (day, root, leaves) VALUES ($1, $2, $3)
		ON CONFLICT (day) DO UPDATE SET root = EXCLUDED.root, leaves = EXCLUDED.leaves, created_at = now()`, day, root, len(heads)); err != nil {
		fail(w, 500, err)
		return
	}
	writeJSON(w, map[string]any{"day": day, "root": root, "leaves": len(heads)})
}

var publicTmpl = template.Must(template.New("p").Parse(`<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Resilience Passport · {{.ID}}</title>
<link rel="stylesheet" href="/style.css"></head><body class="passport-page"><main class="pp">
<h1>Resilience Passport</h1><p class="muted">Dharohar home <b>{{.ID}}</b> · {{.Village}}, {{.District}}</p>
{{if .Verify.OK}}<p class="badge ok">Record intact: {{.Verify.Entries}} entries, hash chain verified</p>
{{else}}<p class="badge bad">Record tampered at entry {{.Verify.BrokenAt}}: {{.Verify.Problem}}</p>{{end}}
<table><thead><tr><th>#</th><th>Date</th><th>Event</th><th>Details</th></tr></thead><tbody>
{{range .Entries}}<tr><td>{{.Idx}}</td><td>{{.CreatedAt.Format "2006-01-02"}}</td><td>{{.Kind}}</td><td><code>{{printf "%s" .Body}}</code></td></tr>{{end}}
</tbody></table><p class="muted small">Chain head: <code>{{.Verify.Head}}</code><br>Each entry's SHA-256 covers the previous one, so no past entry can be changed unnoticed.
Family names and phone numbers are never shown here.</p></main></body></html>`))

func (s *server) publicPassport(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var village, district string
	err := s.d.QueryRowContext(r.Context(), `SELECT village_name, district FROM houses WHERE id = $1`, id).Scan(&village, &district)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	entries, err := s.passportEntries(r.Context(), id)
	if err != nil {
		http.Error(w, "error", 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = publicTmpl.Execute(w, map[string]any{"ID": id, "Village": village, "District": district, "Entries": entries, "Verify": passport.Verify(entries)})
}
