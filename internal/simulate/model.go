// Package simulate models what a Dharohar home's sensors would read: diurnal
// temperatures, fan/AC power draw, battery, and flood water that reaches villages
// near the river first.
package simulate

import (
	"hash/fnv"
	"math"
	"math/rand"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/fleet"
)

// Flood describes one flood event.
type Flood struct {
	Villages map[string]bool // village ids that flood
	Start    time.Time       // when water starts rising at the river bank
	Rise     time.Duration   // time to reach the peak
	Hold     time.Duration   // time at the peak
	Recede   time.Duration   // time to drain
	PeakCM   float64         // peak depth at a village on the bank
	// Spread is how much later the water arrives per km from the river.
	Spread time.Duration
}

func houseHash(id string) float64 {
	h := fnv.New32a()
	h.Write([]byte(id))
	return float64(h.Sum32()%1000) / 1000
}

// WaterLevel returns the true water depth around a house (cm, before sensor noise).
func (f *Flood) WaterLevel(h fleet.House, t time.Time) float64 {
	if f == nil || !f.Villages[h.Village.ID] {
		return 0
	}
	delay := time.Duration(h.Village.RiverKM * float64(f.Spread))
	tt := t.Sub(f.Start.Add(delay))
	peak := f.PeakCM * math.Max(0.55, 1.15-0.12*h.Village.RiverKM)
	var lvl float64
	switch {
	case tt < 0:
		return 0
	case tt < f.Rise:
		x := float64(tt) / float64(f.Rise)
		lvl = peak * x * x * (3 - 2*x) // smoothstep: slow start, fast middle, slow top
	case tt < f.Rise+f.Hold:
		lvl = peak
	case tt < f.Rise+f.Hold+f.Recede:
		x := float64(tt-f.Rise-f.Hold) / float64(f.Recede)
		lvl = peak * (1 - x)
	default:
		return 0
	}
	// Houses on slightly higher ground see less water.
	lvl -= houseHash(h.ID) * 20
	return math.Max(0, lvl)
}

// Outdoor returns the outdoor temperature (°C): a daily cycle peaking mid-afternoon.
func Outdoor(h fleet.House, t time.Time) float64 {
	hour := float64(t.UTC().Add(5*time.Hour+30*time.Minute).Hour()) + float64(t.Minute())/60
	return 29 + 5*math.Sin(2*math.Pi*(hour-9)/24) + (houseHash(h.Village.ID)-0.5)*2
}

// Indoor returns the indoor temperature: Dharohar homes (jaali, thick walls, raised
// floor) run cooler than a conventional brick-and-concrete control house. Houses differ
// (orientation, shade), so each gets its own offset.
func Indoor(h fleet.House, outdoor float64) float64 {
	own := (houseHash(h.ID+"t") - 0.5) * 3
	if h.IsControl {
		return outdoor + 1 + own
	}
	return outdoor - 2.5 + own
}

// Power returns household power draw (W): a per-house base load (lights, TV, pump:
// 60-260 W) plus fans/coolers that work harder above 28 °C indoors.
func Power(h fleet.House, indoor float64) float64 {
	base := 60 + houseHash(h.ID+"p")*200
	cooling := 18.0
	if h.IsControl {
		cooling = 22 // same appliances, used harder in a hotter house
	}
	return base + math.Max(0, indoor-28)*cooling
}

// Sample returns one set of (noisy) sensor values.
func Sample(h fleet.House, f *Flood, t time.Time, rng *rand.Rand) (water, indoor, outdoor, power float64) {
	water = math.Max(0, f.WaterLevel(h, t)+rng.NormFloat64()*1.2)
	outdoor = Outdoor(h, t) + rng.NormFloat64()*0.3
	indoor = Indoor(h, outdoor) + rng.NormFloat64()*0.3
	power = math.Max(0, Power(h, indoor)+rng.NormFloat64()*25)
	return round1(water), round1(indoor), round1(outdoor), math.Round(power)
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
