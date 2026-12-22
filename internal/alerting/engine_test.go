package alerting

import (
	"fmt"
	"testing"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

var t0 = time.Date(2027, 7, 14, 3, 0, 0, 0, time.UTC)

func rd(house string, seq uint64, minute float64, level float64) *telemetry.Reading {
	ts := t0.Add(time.Duration(minute * float64(time.Minute)))
	return &telemetry.Reading{HouseID: house, Seq: seq, TS: ts, ReceivedAt: ts, WaterLevelCM: level}
}

// feed applies (minute, level) pairs every 30 s style and returns the house-scope transitions.
func feed(e *Engine, house string, pts [][2]float64) []string {
	var got []string
	for i, p := range pts {
		for _, a := range e.Apply(rd(house, uint64(i+1), p[0], p[1]), "V01", "MAJ") {
			if a.Scope == "house" {
				got = append(got, a.To)
			}
		}
	}
	return got
}

func series(from, to, minutes float64, step float64) [][2]float64 {
	var out [][2]float64
	n := int(minutes / step)
	for i := 0; i <= n; i++ {
		f := float64(i) / float64(n)
		out = append(out, [2]float64{float64(i) * step, from + (to-from)*f})
	}
	return out
}

func eq(a, b []string) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

func TestEscalation(t *testing.T) {
	cases := []struct {
		name string
		pts  [][2]float64
		want []string
	}{
		{"calm", series(0, 5, 60, 0.5), nil},
		{"slow rise through every level", series(0, 100, 600, 0.5), []string{"WATCH", "WARNING", "DANGER"}},
		{"jump straight to danger", [][2]float64{{0, 0}, {0.5, 95}}, []string{"DANGER"}},
		{"fast rise below warning line", series(5, 40, 8, 0.5), []string{"WARNING"}},
		{"fast rise but still shallow", series(0, 15, 5, 0.5), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := New(DefaultRules())
			if got := feed(e, "H1", c.pts); !eq(got, c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
		})
	}
}

// A level hovering around the WARNING line must not flap.
func TestHysteresisStopsFlapping(t *testing.T) {
	e := New(DefaultRules())
	var pts [][2]float64
	for i := 0; i < 240; i++ { // 2 hours of 59 / 61 / 59 / 61 ...
		lvl := 59.0
		if i%2 == 1 {
			lvl = 61
		}
		pts = append(pts, [2]float64{float64(i) * 0.5, lvl})
	}
	got := feed(e, "H1", pts)
	if !eq(got, []string{"WATCH", "WARNING"}) {
		t.Fatalf("flapping: %v", got)
	}
}

func TestClearsAfterSustainedDrop(t *testing.T) {
	e := New(DefaultRules())
	pts := [][2]float64{{0, 70}}
	for m := 0.5; m <= 40; m += 0.5 {
		pts = append(pts, [2]float64{m, 10})
	}
	got := feed(e, "H1", pts)
	if !eq(got, []string{"WARNING", "NORMAL"}) {
		t.Fatalf("got %v", got)
	}
}

// The same readings delivered twice, or out of order, give the same alerts.
func TestDuplicatesAndOrder(t *testing.T) {
	pts := series(0, 100, 120, 0.5)
	a := New(DefaultRules())
	want := feed(a, "H1", pts)

	b := New(DefaultRules())
	var got []string
	for i := range pts {
		r := rd("H1", uint64(i+1), pts[i][0], pts[i][1])
		for k := 0; k < 3; k++ { // QoS 1 redelivery
			for _, al := range b.Apply(r, "V01", "MAJ") {
				if al.Scope == "house" {
					got = append(got, al.To)
				}
			}
		}
	}
	if !eq(got, want) || b.Stats.Duplicates != int64(2*len(pts)) {
		t.Fatalf("dups: got %v want %v (dups %d)", got, want, b.Stats.Duplicates)
	}

	// Swap neighbours: events still judged by device time.
	c := New(DefaultRules())
	var got2 []string
	for i := 0; i+1 < len(pts); i += 2 {
		for _, j := range []int{i + 1, i} {
			for _, al := range c.Apply(rd("H1", uint64(j+1), pts[j][0], pts[j][1]), "V01", "MAJ") {
				if al.Scope == "house" {
					got2 = append(got2, al.To)
				}
			}
		}
	}
	if !eq(got2, want) {
		t.Fatalf("reordered: got %v want %v", got2, want)
	}
}

func TestAlertIDsAreDeterministic(t *testing.T) {
	pts := series(0, 100, 300, 0.5)
	ids := func() []string {
		e := New(DefaultRules())
		var out []string
		for i, p := range pts {
			for _, a := range e.Apply(rd("H1", uint64(i+1), p[0], p[1]), "V01", "MAJ") {
				out = append(out, a.ID)
			}
		}
		return out
	}
	if a, b := ids(), ids(); !eq(a, b) || len(a) == 0 {
		t.Fatalf("ids differ: %v vs %v", a, b)
	}
}

func TestVillageDanger(t *testing.T) {
	e := New(DefaultRules())
	var village []Alert
	for h := 0; h < 20; h++ {
		lvl := 5.0
		if h < 7 { // 35% of houses flooded
			lvl = 70
		}
		for _, a := range e.Apply(rd(fmt.Sprintf("H%02d", h), 1, 0, lvl), "V01", "MAJ") {
			if a.Scope == "village" {
				village = append(village, a)
			}
		}
	}
	if len(village) != 1 || village[0].To != "DANGER" {
		t.Fatalf("village alerts: %+v", village)
	}
}

func TestOfflineSensor(t *testing.T) {
	e := New(DefaultRules())
	e.Apply(rd("H1", 1, 0, 45), "V01", "MAJ")
	if got := e.Tick(t0.Add(10 * time.Minute)); len(got) != 0 {
		t.Fatalf("too early: %v", got)
	}
	got := e.Tick(t0.Add(16 * time.Minute))
	if len(got) != 1 || got[0].To != "OFFLINE" {
		t.Fatalf("offline: %+v", got)
	}
	back := e.Apply(rd("H1", 2, 17, 45), "V01", "MAJ")
	if len(back) == 0 || back[0].To != "ONLINE" {
		t.Fatalf("online: %+v", back)
	}
}

func BenchmarkApply(b *testing.B) {
	e := New(DefaultRules())
	houses := make([]string, 10000)
	for i := range houses {
		houses[i] = fmt.Sprintf("MAJ-V%02d-%04d", i%20, i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h := houses[i%len(houses)]
		seq := uint64(i/len(houses) + 1)
		e.Apply(rd(h, seq, float64(seq)*0.5, 10), fmt.Sprintf("V%02d", i%20), "MAJ")
	}
}

type fakeModel struct{ calls int }

func (f *fakeModel) Predict(seq [][]float32) []float32 {
	f.calls++
	last := seq[len(seq)-1][0]
	return []float32{last + 20, last + 40, last + 60} // "water is coming"
}

// The forecaster runs once a minute for wet houses with a full hour of history and
// raises one WARNING_EXPECTED per house before the WARNING threshold is reached.
func TestForecastAlert(t *testing.T) {
	e := New(DefaultRules())
	m := &fakeModel{}
	e.Model = m
	var got []Alert
	for minute := 0; minute <= 70; minute++ {
		for h := 0; h < 12; h++ {
			lvl := 5.0
			if minute > 62 {
				lvl = 15 // wet, but far below WARNING
			}
			for _, a := range e.Apply(rd(fmt.Sprintf("H%02d", h), uint64(minute+1), float64(minute), lvl), "V01", "MAJ") {
				if a.Scope == "forecast" {
					got = append(got, a)
				}
			}
		}
	}
	if len(got) != 12 {
		t.Fatalf("want one forecast alert per house, got %d", len(got))
	}
	if got[0].To != "WARNING_EXPECTED" || m.calls < 12 {
		t.Fatalf("%+v calls=%d", got[0], m.calls)
	}
}

// A WARNING raised by the rate-of-rise rule at a low level must not be cleared by the
// next reading whose rise is a little smaller (found by the chaos run, fixed with Since).
func TestRiseWarningDoesNotFlap(t *testing.T) {
	e := New(DefaultRules())
	pts := series(5, 22, 9, 0.5)      // fast rise to 22 cm: WARNING by rate of rise
	for m := 9.5; m <= 15; m += 0.5 { // then the level stalls just above 20 cm
		pts = append(pts, [2]float64{m, 21})
	}
	if got := feed(e, "H1", pts); !eq(got, []string{"WARNING"}) {
		t.Fatalf("got %v", got)
	}
}
