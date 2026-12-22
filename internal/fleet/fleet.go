// Package fleet generates the (simulated) set of Dharohar homes deterministically,
// so the simulator, the database seeder and the checker all agree on house ids,
// villages and locations without talking to each other.
package fleet

import (
	"fmt"
	"math"
	"math/rand"
)

// Village is a cluster of houses near a river.
type Village struct {
	ID       string
	Name     string
	District string
	Lat, Lng float64
	// RiverKM is the village's distance from the river bank; closer villages flood first.
	RiverKM float64
}

// House is one Dharohar home.
type House struct {
	ID       string
	Village  Village
	Design   string // DFH-1 flood home, or CTRL for a conventional brick house used as a baseline
	Lat, Lng float64
	// Elevation of the raised floor relative to the village's typical flood line, in cm.
	PlinthCM  float64
	IsControl bool
	Phone     string
	Lang      string
}

// Places in Assam's flood belt (Brahmaputra and its tributaries); coordinates are approximate.
var villageSeeds = []Village{
	{Name: "Kamalabari", District: "MAJ", Lat: 26.955, Lng: 94.183, RiverKM: 2.1},
	{Name: "Garamur", District: "MAJ", Lat: 26.968, Lng: 94.165, RiverKM: 3.0},
	{Name: "Jengraimukh", District: "MAJ", Lat: 27.020, Lng: 94.290, RiverKM: 0.8},
	{Name: "Salmora", District: "MAJ", Lat: 26.905, Lng: 94.120, RiverKM: 0.5},
	{Name: "Auniati", District: "MAJ", Lat: 26.930, Lng: 94.145, RiverKM: 1.2},
	{Name: "Ratanpur", District: "MAJ", Lat: 26.985, Lng: 94.230, RiverKM: 1.6},
	{Name: "Dhemaji", District: "DHE", Lat: 27.483, Lng: 94.583, RiverKM: 4.0},
	{Name: "Sissiborgaon", District: "DHE", Lat: 27.420, Lng: 94.740, RiverKM: 1.0},
	{Name: "Jonai", District: "DHE", Lat: 27.830, Lng: 95.220, RiverKM: 2.5},
	{Name: "Gogamukh", District: "DHE", Lat: 27.340, Lng: 94.470, RiverKM: 1.8},
	{Name: "Machkhowa", District: "DHE", Lat: 27.520, Lng: 94.660, RiverKM: 0.6},
	{Name: "Silapathar", District: "DHE", Lat: 27.600, Lng: 94.720, RiverKM: 3.2},
	{Name: "Narayanpur", District: "LKP", Lat: 26.950, Lng: 93.860, RiverKM: 2.2},
	{Name: "Dhakuakhana", District: "LKP", Lat: 27.200, Lng: 94.480, RiverKM: 0.9},
	{Name: "Bihpuria", District: "LKP", Lat: 27.010, Lng: 93.920, RiverKM: 1.4},
	{Name: "Ghilamara", District: "LKP", Lat: 27.150, Lng: 94.300, RiverKM: 0.7},
	{Name: "Nowboicha", District: "LKP", Lat: 27.180, Lng: 93.980, RiverKM: 2.8},
	{Name: "Boginadi", District: "LKP", Lat: 27.270, Lng: 94.020, RiverKM: 1.1},
	{Name: "Morigaon", District: "MRG", Lat: 26.250, Lng: 92.340, RiverKM: 3.5},
	{Name: "Mayong", District: "MRG", Lat: 26.260, Lng: 92.040, RiverKM: 1.3},
}

// Villages returns the villages with ids V01..V20.
func Villages() []Village {
	out := make([]Village, len(villageSeeds))
	for i, v := range villageSeeds {
		v.ID = fmt.Sprintf("V%02d", i+1)
		out[i] = v
	}
	return out
}

// HouseID formats a house id: district-village-number, e.g. MAJ-V03-0042.
func HouseID(v Village, n int) string { return fmt.Sprintf("%s-%s-%04d", v.District, v.ID, n) }

// Generate returns n houses spread across the villages. 10% are control houses.
func Generate(n int, seed int64) []House {
	rng := rand.New(rand.NewSource(seed))
	vs := Villages()
	out := make([]House, 0, n)
	for i := 0; i < n; i++ {
		v := vs[i%len(vs)]
		num := i/len(vs) + 1
		ang := rng.Float64() * 2 * math.Pi
		r := 0.012 * math.Sqrt(rng.Float64()) // ~1.3 km radius
		h := House{
			ID:        HouseID(v, num),
			Village:   v,
			Design:    "DFH-1",
			Lat:       v.Lat + r*math.Sin(ang),
			Lng:       v.Lng + r*math.Cos(ang),
			PlinthCM:  90 + rng.Float64()*30,
			IsControl: num%10 == 0,
			Phone:     fmt.Sprintf("+9190%08d", i),
			Lang:      []string{"as", "hi", "as", "as", "en"}[rng.Intn(5)],
		}
		if h.IsControl {
			h.Design = "CTRL"
			h.PlinthCM = 20 + rng.Float64()*15
		}
		out = append(out, h)
	}
	return out
}
