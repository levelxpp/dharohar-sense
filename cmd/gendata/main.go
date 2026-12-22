// Command gendata writes a training set for the flood forecaster and the sensor
// anomaly detector, using the same physical model as the simulator but with many
// randomised flood events (including near-misses that never reach the warning line)
// and injected sensor faults with labels.
//
// Output is one row per (scenario, house, minute), with the same features the alert
// engine computes in production: the house's level, its village's mean level and the
// highest village mean in its district, all at 1-minute resolution.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/fleet"
	"github.com/levelxpp/dharohar-sense/internal/simulate"
)

func main() {
	scenarios := flag.Int("scenarios", 300, "number of flood events")
	houses := flag.Int("houses", 2000, "fleet size to draw from")
	perVillage := flag.Int("per-village", 12, "houses sampled per village per scenario")
	minutes := flag.Int("minutes", 360, "length of each scenario")
	faultRate := flag.Float64("fault-rate", 0.04, "fraction of house-scenarios with an injected sensor fault")
	out := flag.String("out", "ml/data/floods.csv", "output CSV")
	seed := flag.Int64("seed", 7, "random seed")
	flag.Parse()

	rng := rand.New(rand.NewSource(*seed))
	fl := fleet.Generate(*houses, 1)
	byVillage := map[string][]fleet.House{}
	for _, h := range fl {
		byVillage[h.Village.ID] = append(byVillage[h.Village.ID], h)
	}
	villages := fleet.Villages()
	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	w := bufio.NewWriterSize(f, 1<<20)
	defer w.Flush()
	fmt.Fprintln(w, "scenario,kind,house,village,district,river_km,minute,level,true_level,village_mean,district_max,fault")

	t0 := time.Date(2027, 7, 1, 0, 0, 0, 0, time.UTC)
	rows := 0
	for s := 0; s < *scenarios; s++ {
		// Event type: 60% real floods, 25% near-misses (peak 25-55 cm), 15% calm.
		kind := "flood"
		peak := 70 + rng.Float64()*120
		switch r := rng.Float64(); {
		case r < 0.15:
			kind, peak = "calm", 0
		case r < 0.40:
			kind, peak = "near_miss", 25+rng.Float64()*30
		}
		fd := &simulate.Flood{Villages: map[string]bool{},
			Start:  t0.Add(time.Duration(30+rng.Intn(120)) * time.Minute),
			Rise:   time.Duration(15+rng.Intn(90)) * time.Minute,
			Hold:   time.Duration(rng.Intn(60)) * time.Minute,
			Recede: time.Duration(30+rng.Intn(120)) * time.Minute,
			PeakCM: peak, Spread: time.Duration(1+rng.Intn(6)) * time.Minute}
		district := []string{"MAJ", "DHE", "LKP", "MRG"}[rng.Intn(4)]
		for _, v := range villages {
			if v.District == district && kind != "calm" && rng.Float64() < 0.8 {
				fd.Villages[v.ID] = true
			}
		}
		// Sample houses: all villages of the district (so district features are real).
		type hs struct {
			h       fleet.House
			fault   string
			faultAt int
			levels  []float64
			truth   []float64
		}
		var sample []*hs
		for _, v := range villages {
			if v.District != district {
				continue
			}
			pool := byVillage[v.ID]
			for i := 0; i < *perVillage && i < len(pool); i++ {
				x := &hs{h: pool[rng.Intn(len(pool))]}
				if rng.Float64() < *faultRate {
					x.fault = []string{"stuck", "spike", "drift", "dropout"}[rng.Intn(4)]
					x.faultAt = 60 + rng.Intn(*minutes-120)
				}
				sample = append(sample, x)
			}
		}
		for _, x := range sample {
			x.levels = make([]float64, *minutes)
			x.truth = make([]float64, *minutes)
			for m := 0; m < *minutes; m++ {
				at := t0.Add(time.Duration(m) * time.Minute)
				truth := fd.WaterLevel(x.h, at)
				lvl := math.Max(0, truth+rng.NormFloat64()*1.2)
				if x.fault != "" && m >= x.faultAt {
					switch x.fault {
					case "stuck": // sensor freezes at its last value
						lvl = x.levels[x.faultAt-1]
					case "spike": // occasional reflections off debris
						if rng.Float64() < 0.08 {
							lvl += 60 + rng.Float64()*80
						}
					case "drift": // mount sags: slow offset
						lvl += float64(m-x.faultAt) * 0.25
					case "dropout": // reads zero (no echo)
						if rng.Float64() < 0.5 {
							lvl = 0
						}
					}
				}
				x.levels[m] = math.Round(lvl*10) / 10
				x.truth[m] = truth
			}
		}
		// Features computed like production: village mean of current readings, district max of village means.
		for m := 0; m < *minutes; m++ {
			sum, cnt := map[string]float64{}, map[string]int{}
			for _, x := range sample {
				sum[x.h.Village.ID] += x.levels[m]
				cnt[x.h.Village.ID]++
			}
			dmax := 0.0
			for v, s := range sum {
				dmax = math.Max(dmax, s/float64(cnt[v]))
			}
			for _, x := range sample {
				vm := sum[x.h.Village.ID] / float64(cnt[x.h.Village.ID])
				label := ""
				if x.fault != "" && m >= x.faultAt {
					label = x.fault
				}
				fmt.Fprintf(w, "%d,%s,%s,%s,%s,%.1f,%d,%.1f,%.1f,%.2f,%.2f,%s\n", s, kind, x.h.ID, x.h.Village.ID, district,
					x.h.Village.RiverKM, m, x.levels[m], x.truth[m], vm, dmax, label)
				rows++
			}
		}
	}
	log.Printf("wrote %d rows to %s", rows, *out)
}
