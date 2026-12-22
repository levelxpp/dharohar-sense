// Package alerting turns a stream of readings into flood alerts.
//
// Every house runs a small state machine NORMAL → WATCH → WARNING → DANGER driven by
// event time (the device's timestamp), not arrival time, so a device that was offline
// and uploads its backlog late is judged on when the water actually rose.
//
//   - Escalation is immediate: one reading over a threshold, or a fast rise, is enough.
//   - De-escalation needs the water to stay below the current threshold minus a
//     hysteresis band for ClearFor, so a level hovering at a threshold does not
//     produce an SMS every minute (flapping).
//   - A village goes to DANGER when a large share of its houses are in WARNING or
//     worse, or have gone silent while the water was already high (a drowned sensor
//     stops reporting — silence during a flood is itself a signal).
//   - Alert ids are derived from the reading that caused them, so replaying the same
//     readings after a crash yields the same ids and downstream deduplication works.
//
// The engine is a pure data structure (no I/O), which is what makes it easy to test.
package alerting

import (
	"fmt"
	"sort"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

// Level is a house or village alert level.
type Level int

const (
	Normal Level = iota
	Watch
	Warning
	Danger
)

var levelNames = [...]string{"NORMAL", "WATCH", "WARNING", "DANGER"}

func (l Level) String() string { return levelNames[l] }

// Rules are the thresholds. They live in configuration, not code.
type Rules struct {
	WatchCM, WarningCM, DangerCM float64       // water depth at the house
	RiseCM                       float64       // a rise of this much within RiseWindow ...
	RiseWindow                   time.Duration // ... raises WARNING even below WarningCM
	RiseMinCM                    float64       // ... once the level is at least this
	HysteresisCM                 float64       // de-escalate only below threshold - this
	ClearFor                     time.Duration // ... sustained for this long
	OfflineAfter                 time.Duration // no reading for this long = sensor offline
	LateLimit                    time.Duration // readings older than newest-ts minus this are stored but not alerted on
	VillageDangerFrac            float64       // share of houses at WARNING+ (or silent while high) that makes the village DANGER
	VillageClearFrac             float64       // village returns to NORMAL below this share
	VillageMinHouses             int           // ignore village rule for tiny samples
}

// DefaultRules are tuned for a raised (stilt) flood home.
func DefaultRules() Rules {
	return Rules{
		WatchCM: 30, WarningCM: 60, DangerCM: 90,
		RiseCM: 15, RiseWindow: 10 * time.Minute, RiseMinCM: 20,
		HysteresisCM: 5, ClearFor: 20 * time.Minute,
		OfflineAfter: 15 * time.Minute, LateLimit: 30 * time.Minute,
		VillageDangerFrac: 0.30, VillageClearFrac: 0.10, VillageMinHouses: 10,
	}
}

func (r Rules) threshold(l Level) float64 {
	switch l {
	case Watch:
		return r.WatchCM
	case Warning:
		return r.WarningCM
	case Danger:
		return r.DangerCM
	}
	return 0
}

func (r Rules) levelFor(cm float64) Level {
	switch {
	case cm >= r.DangerCM:
		return Danger
	case cm >= r.WarningCM:
		return Warning
	case cm >= r.WatchCM:
		return Watch
	}
	return Normal
}

// Alert is a state change worth telling someone about.
type Alert struct {
	ID         string    `json:"alert_id"`
	Scope      string    `json:"scope"` // house | village | sensor
	HouseID    string    `json:"house_id,omitempty"`
	Village    string    `json:"village"`
	District   string    `json:"district"`
	From       string    `json:"from_state"`
	To         string    `json:"to_state"`
	Reason     string    `json:"reason"`
	LevelCM    float64   `json:"level_cm"`
	ReadingTS  time.Time `json:"reading_ts"`
	ReceivedAt time.Time `json:"received_at"`
}

// Point is one reading kept in a house's sliding window.
type Point struct {
	TS    int64   `json:"t"` // unix ms, event time
	Level float32 `json:"l"`
	Seq   uint64  `json:"s"`
}

// House is the per-house state. Exported for snapshotting.
type House struct {
	Village   string  `json:"v"`
	District  string  `json:"d"`
	Level     Level   `json:"lv"`
	Since     int64   `json:"sn"` // event time (ms) the house entered Level
	Window    []Point `json:"w"`  // sorted by TS
	MaxTS     int64   `json:"mt"`
	LastSeen  int64   `json:"ls"` // received_at of the newest reading, unix ms (wall clock)
	LastSeq   uint64  `json:"lq"`
	LastLevel float32 `json:"ll"`
	Offline   bool    `json:"off"`

	// Forecasting features: 1-minute mean levels, oldest first (at most Model.History).
	Bins       []float32 `json:"b,omitempty"`
	CurMin     int64     `json:"cm,omitempty"` // minute index of the bin being filled
	BinSum     float32   `json:"bs,omitempty"`
	BinN       int32     `json:"bn,omitempty"`
	Forecasted bool      `json:"fc,omitempty"` // a WARNING_EXPECTED alert is active
}

// VillageState is per-village state.
type VillageState struct {
	District string `json:"d"`
	Level    Level  `json:"lv"`
	Total    int    `json:"n"` // houses seen
	Bad      int    `json:"b"` // houses at WARNING+ or silent while high
}

// State is everything the engine remembers. It is serialised into snapshots.
type State struct {
	Houses   map[string]*House        `json:"h"`
	Villages map[string]*VillageState `json:"vs"`

	CurMinute int64 `json:"cmin,omitempty"` // newest minute of event time seen
}

// Forecaster predicts future water levels from History minutes of
// [house level, village mean, district max]. See internal/forecast.
type Forecaster interface {
	Predict(seq [][]float32) []float32
}

// Stats counts what the engine did.
type Stats struct {
	Applied, Duplicates, Late, Alerts, Forecasts int64
	ForecastNanos                                int64
}

// Engine evaluates readings.
type Engine struct {
	R     Rules
	S     State
	Stats Stats

	Model       Forecaster
	History     int     // minutes of history the model needs
	ForecastMin float64 // only forecast houses already this wet (cm)
}

// New returns an empty engine.
func New(r Rules) *Engine {
	return &Engine{R: r, S: State{Houses: map[string]*House{}, Villages: map[string]*VillageState{}}, History: 60, ForecastMin: 10}
}

// Restore replaces the state (from a snapshot).
func (e *Engine) Restore(s State) {
	if s.Houses == nil {
		s.Houses = map[string]*House{}
	}
	if s.Villages == nil {
		s.Villages = map[string]*VillageState{}
	}
	e.S = s
}

func ms(t time.Time) int64        { return t.UnixMilli() }
func fromMS(v int64) time.Time    { return time.UnixMilli(v).UTC() }
func alertID(parts ...any) string { return fmt.Sprint(parts...) }

// Apply feeds one reading (with village/district already known) and returns any alerts.
func (e *Engine) Apply(r *telemetry.Reading, village, district string) []Alert {
	h := e.S.Houses[r.HouseID]
	if h == nil {
		h = &House{Village: village, District: district}
		e.S.Houses[r.HouseID] = h
		e.vstate(village, district).Total++
	}
	wasBad := e.bad(h)
	ts := ms(r.TS)
	recv := ms(r.ReceivedAt)

	// Duplicate (QoS 1 redelivery, gateway retry, replay after crash)?
	for _, p := range h.Window {
		if p.Seq == r.Seq {
			e.Stats.Duplicates++
			return nil
		}
	}
	if r.Seq <= h.LastSeq && ts <= h.MaxTS-int64(e.R.LateLimit/time.Millisecond) {
		e.Stats.Duplicates++ // older than anything we still hold: already processed or too late
		return nil
	}
	var out []Alert
	if recv > h.LastSeen {
		h.LastSeen = recv
	}
	if h.Offline {
		h.Offline = false
		out = append(out, Alert{
			ID: alertID(r.HouseID, "/online/", r.Seq), Scope: "sensor", HouseID: r.HouseID,
			Village: h.Village, District: h.District, From: "OFFLINE", To: "ONLINE",
			Reason: "sensor reporting again", LevelCM: r.WaterLevelCM, ReadingTS: r.TS, ReceivedAt: r.ReceivedAt,
		})
		e.adjust(h, wasBad)
		wasBad = e.bad(h)
	}
	if h.MaxTS != 0 && ts < h.MaxTS-int64(e.R.LateLimit/time.Millisecond) {
		e.Stats.Late++ // too old to change the present state; stored by ingest, not alerted on
		return out
	}
	e.Stats.Applied++

	// Insert in event-time order and trim the window.
	pt := Point{TS: ts, Level: float32(r.WaterLevelCM), Seq: r.Seq}
	i := sort.Search(len(h.Window), func(i int) bool { return h.Window[i].TS > ts })
	h.Window = append(h.Window, Point{})
	copy(h.Window[i+1:], h.Window[i:])
	h.Window[i] = pt
	if ts > h.MaxTS {
		h.MaxTS = ts
	}
	if r.Seq > h.LastSeq {
		h.LastSeq = r.Seq
	}
	keep := e.R.ClearFor
	if e.R.RiseWindow > keep {
		keep = e.R.RiseWindow
	}
	cut := h.MaxTS - int64((keep+5*time.Minute)/time.Millisecond)
	j := 0
	for j < len(h.Window) && h.Window[j].TS < cut {
		j++
	}
	if j > 0 {
		h.Window = append(h.Window[:0], h.Window[j:]...)
	}
	latest := h.Window[len(h.Window)-1]
	h.LastLevel = latest.Level
	e.bin(h, ts, float32(r.WaterLevelCM))

	target, reason := e.evaluate(h)
	if target != h.Level {
		from := h.Level
		h.Level = target
		h.Since = latest.TS
		out = append(out, Alert{
			ID: alertID(r.HouseID, "/", target, "/", latest.Seq), Scope: "house", HouseID: r.HouseID,
			Village: h.Village, District: h.District, From: from.String(), To: target.String(),
			Reason: reason, LevelCM: float64(latest.Level), ReadingTS: fromMS(latest.TS), ReceivedAt: r.ReceivedAt,
		})
	}
	if h.Level == Normal && float64(h.LastLevel) < e.ForecastMin {
		h.Forecasted = false // the house is dry again: a future rise may be forecast anew
	}
	e.adjust(h, wasBad)
	out = append(out, e.village(h.Village, r)...)
	if m := ts / 60000; m > e.S.CurMinute {
		out = append(out, e.advanceMinute(m)...)
	}
	e.Stats.Alerts += int64(len(out))
	return out
}

// bin folds a reading into the house's 1-minute series (event time).
func (e *Engine) bin(h *House, ts int64, level float32) {
	m := ts / 60000
	switch {
	case h.CurMin == 0:
		h.CurMin, h.BinSum, h.BinN = m, level, 1
	case m == h.CurMin:
		h.BinSum += level
		h.BinN++
	case m > h.CurMin:
		v := h.BinSum / float32(max(h.BinN, 1))
		gap := m - h.CurMin
		if gap > int64(e.History) {
			gap = int64(e.History)
		}
		for i := int64(0); i < gap; i++ { // carry the last value across missing minutes
			h.Bins = append(h.Bins, v)
		}
		if over := len(h.Bins) - e.History; over > 0 {
			h.Bins = append(h.Bins[:0], h.Bins[over:]...)
		}
		h.CurMin, h.BinSum, h.BinN = m, level, 1
	}
	// m < CurMin: a late reading inside the current window; the minute is already closed.
}

// advanceMinute runs once per minute of event time. It builds the village-mean and
// district-max series from the houses' own 1-minute bins (so it is correct even while
// devices are uploading old backlog) and runs the forecaster for houses that are wet
// but not yet at WARNING.
func (e *Engine) advanceMinute(m int64) []Alert {
	e.S.CurMinute = m
	if e.Model == nil {
		return nil
	}
	H := e.History
	vsum := map[string][]float32{}
	vcnt := map[string]int{}
	vdist := map[string]string{}
	var ids []string
	for id, h := range e.S.Houses {
		if len(h.Bins) < H {
			continue
		}
		s := vsum[h.Village]
		if s == nil {
			s = make([]float32, H)
			vsum[h.Village] = s
		}
		b := h.Bins[len(h.Bins)-H:]
		for i := range s {
			s[i] += b[i]
		}
		vcnt[h.Village]++
		vdist[h.Village] = h.District
		if !h.Forecasted && h.Level < Warning && float64(h.LastLevel) >= e.ForecastMin && !h.Offline {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	dmax := map[string][]float32{}
	for v, s := range vsum {
		for i := range s {
			s[i] /= float32(vcnt[v])
		}
		d := dmax[vdist[v]]
		if d == nil {
			d = make([]float32, H)
			dmax[vdist[v]] = d
		}
		for i := range s {
			if s[i] > d[i] {
				d[i] = s[i]
			}
		}
	}
	sort.Strings(ids)
	var out []Alert
	for _, id := range ids {
		h := e.S.Houses[id]
		vh, dh := vsum[h.Village], dmax[h.District]
		b := h.Bins[len(h.Bins)-H:]
		seq := make([][]float32, H)
		for i := 0; i < H; i++ {
			seq[i] = []float32{b[i], vh[i], dh[i]}
		}
		t := time.Now()
		pred := e.Model.Predict(seq)
		e.Stats.ForecastNanos += time.Since(t).Nanoseconds()
		e.Stats.Forecasts++
		peak, at := float32(0), 0
		for k, p := range pred {
			if p > peak {
				peak, at = p, k
			}
		}
		if float64(peak) < e.R.WarningCM {
			continue
		}
		h.Forecasted = true
		horizon := (at + 1) * 10
		out = append(out, Alert{
			ID: alertID(id, "/forecast/", m), Scope: "forecast", HouseID: id, Village: h.Village, District: h.District,
			From: h.Level.String(), To: "WARNING_EXPECTED",
			Reason:  fmt.Sprintf("model forecasts %.0f cm within %d min (now %.0f cm)", peak, horizon, h.LastLevel),
			LevelCM: float64(h.LastLevel), ReadingTS: fromMS(m * 60000), ReceivedAt: fromMS(h.LastSeen),
		})
	}
	return out
}

// evaluate returns the level the house should be at now and why.
func (e *Engine) evaluate(h *House) (Level, string) {
	latest := h.Window[len(h.Window)-1]
	level := float64(latest.Level)
	target := e.R.levelFor(level)
	reason := fmt.Sprintf("water %.0f cm", level)

	// Rate of rise: compare with the lowest level in the last RiseWindow.
	from := latest.TS - int64(e.R.RiseWindow/time.Millisecond)
	minL := level
	for _, p := range h.Window {
		if p.TS >= from && float64(p.Level) < minL {
			minL = float64(p.Level)
		}
	}
	if rise := level - minL; rise >= e.R.RiseCM && level >= e.R.RiseMinCM && target < Warning {
		target = Warning
		reason = fmt.Sprintf("water rose %.0f cm in %s (now %.0f cm)", rise, e.R.RiseWindow, level)
	}

	if target >= h.Level {
		return target, reason
	}
	// De-escalate only after the house has been at its level for ClearFor and the water
	// stayed below (threshold - hysteresis) all that time. The first condition matters for
	// a WARNING raised by the rate-of-rise rule at a low level: without it, the next reading
	// with a slightly smaller rise would clear it at once (flapping).
	since := latest.TS - int64(e.R.ClearFor/time.Millisecond)
	if h.Window[0].TS > since || h.Since > since {
		return h.Level, "" // not enough history yet
	}
	maxL := 0.0
	for _, p := range h.Window {
		if p.TS >= since && float64(p.Level) > maxL {
			maxL = float64(p.Level)
		}
	}
	if maxL >= e.R.threshold(h.Level)-e.R.HysteresisCM {
		return h.Level, ""
	}
	next := e.R.levelFor(maxL)
	return next, fmt.Sprintf("water below %.0f cm for %s", e.R.threshold(h.Level)-e.R.HysteresisCM, e.R.ClearFor)
}

func (e *Engine) vstate(v, district string) *VillageState {
	vs := e.S.Villages[v]
	if vs == nil {
		vs = &VillageState{District: district}
		e.S.Villages[v] = vs
	}
	return vs
}

// bad reports whether a house counts against its village.
func (e *Engine) bad(h *House) bool {
	return h.Level >= Warning || (h.Offline && float64(h.LastLevel) >= e.R.WatchCM)
}

// adjust updates the village counter after a house changed.
func (e *Engine) adjust(h *House, wasBad bool) {
	if now := e.bad(h); now != wasBad {
		vs := e.vstate(h.Village, h.District)
		if now {
			vs.Bad++
		} else {
			vs.Bad--
		}
	}
}

// village re-evaluates a village (O(1): counters are kept incrementally).
func (e *Engine) village(v string, r *telemetry.Reading) []Alert {
	vs := e.S.Villages[v]
	if vs == nil || vs.Total < e.R.VillageMinHouses {
		return nil
	}
	frac := float64(vs.Bad) / float64(vs.Total)
	var to Level
	switch {
	case vs.Level == Normal && frac >= e.R.VillageDangerFrac:
		to = Danger
	case vs.Level == Danger && frac < e.R.VillageClearFrac:
		to = Normal
	default:
		return nil
	}
	from := vs.Level
	vs.Level = to
	return []Alert{{
		ID: alertID("village/", v, "/", to, "/", r.HouseID, "/", r.Seq), Scope: "village", Village: v, District: vs.District,
		From: from.String(), To: to.String(),
		Reason:  fmt.Sprintf("%d of %d houses at WARNING or worse (%.0f%%)", vs.Bad, vs.Total, frac*100),
		LevelCM: r.WaterLevelCM, ReadingTS: r.TS, ReceivedAt: r.ReceivedAt,
	}}
}

// Tick marks houses silent for OfflineAfter (wall clock) as offline and returns the alerts.
func (e *Engine) Tick(now time.Time) []Alert {
	var out []Alert
	limit := ms(now) - int64(e.R.OfflineAfter/time.Millisecond)
	touched := map[string]*House{}
	ids := make([]string, 0)
	for id, h := range e.S.Houses {
		if !h.Offline && h.LastSeen != 0 && h.LastSeen < limit {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids) // deterministic order
	for _, id := range ids {
		h := e.S.Houses[id]
		was := e.bad(h)
		h.Offline = true
		e.adjust(h, was)
		touched[h.Village] = h
		out = append(out, Alert{
			ID: alertID(id, "/offline/", h.LastSeq), Scope: "sensor", HouseID: id, Village: h.Village, District: h.District,
			From: "ONLINE", To: "OFFLINE",
			Reason:  fmt.Sprintf("no reading for %s (last level %.0f cm)", e.R.OfflineAfter, h.LastLevel),
			LevelCM: float64(h.LastLevel), ReadingTS: fromMS(h.MaxTS), ReceivedAt: fromMS(h.LastSeen),
		})
	}
	for v, h := range touched {
		r := &telemetry.Reading{HouseID: "offline-scan", Seq: h.LastSeq, TS: fromMS(h.MaxTS), ReceivedAt: now, WaterLevelCM: float64(h.LastLevel)}
		out = append(out, e.village(v, r)...)
	}
	e.Stats.Alerts += int64(len(out))
	return out
}
