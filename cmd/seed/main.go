// Command seed registers the simulated fleet in the database: one row per house and
// the first entries of each house's Resilience Passport.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/lib/pq"

	"github.com/levelxpp/dharohar-sense/internal/db"
	"github.com/levelxpp/dharohar-sense/internal/fleet"
	"github.com/levelxpp/dharohar-sense/internal/passport"
)

func main() {
	houses := flag.Int("houses", 1000, "number of homes (must match the simulator)")
	seed := flag.Int64("seed", 1, "fleet seed (must match the simulator)")
	flag.Parse()

	d, err := db.Open(db.DSN())
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Migrate(d); err != nil {
		log.Fatal(err)
	}
	fl := fleet.Generate(*houses, *seed)
	var id, dist, vil, vname, design, phone, lang []string
	var plinth, lat, lng []float64
	var ctrl []bool
	for _, h := range fl {
		id = append(id, h.ID)
		dist = append(dist, h.Village.District)
		vil = append(vil, h.Village.ID)
		vname = append(vname, h.Village.Name)
		design = append(design, h.Design)
		plinth = append(plinth, h.PlinthCM)
		lat = append(lat, h.Lat)
		lng = append(lng, h.Lng)
		ctrl = append(ctrl, h.IsControl)
		phone = append(phone, h.Phone)
		lang = append(lang, h.Lang)
	}
	res, err := d.Exec(`INSERT INTO houses (id, district, village, village_name, design, plinth_cm, lat, lng, is_control, phone_e164, lang)
SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::real[], $7::float8[], $8::float8[], $9::bool[], $10::text[], $11::text[])
ON CONFLICT (id) DO NOTHING`, pq.Array(id), pq.Array(dist), pq.Array(vil), pq.Array(vname), pq.Array(design),
		pq.Array(plinth), pq.Array(lat), pq.Array(lng), pq.Array(ctrl), pq.Array(phone), pq.Array(lang))
	if err != nil {
		log.Fatal(err)
	}
	n, _ := res.RowsAffected()
	log.Printf("houses: %d new (%d total requested)", n, len(fl))

	// Passport: a "built" entry for every house without one, and an inspection for some.
	built := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	var ph, pk, pb, pprev, phash []string
	var pidx []int64
	var pat []string
	var have int
	_ = d.QueryRow(`SELECT count(DISTINCT house_id) FROM passport_entries`).Scan(&have)
	if have >= len(fl) {
		log.Printf("passports already seeded")
		return
	}
	for i, h := range fl {
		body, _ := json.Marshal(map[string]any{
			"design": h.Design, "plinth_cm": int(h.PlinthCM), "village": h.Village.Name, "district": h.Village.District,
			"techniques": techniques(h), "certificate": cert(h),
		})
		e, err := passport.Next(h.ID, nil, "built", body, built.Add(time.Duration(i)*time.Minute))
		if err != nil {
			log.Fatal(err)
		}
		entries := []*passport.Entry{e}
		if !h.IsControl && i%3 == 0 {
			ib, _ := json.Marshal(map[string]any{"inspector": fmt.Sprintf("FE-%02d", i%7+1), "posts_ok": true, "ring_beam_ok": true,
				"rainwater_tank_litres": 2000, "notes": "pre-monsoon check"})
			e2, _ := passport.Next(h.ID, e, "inspection", ib, built.Add(60*24*time.Hour+time.Duration(i)*time.Minute))
			entries = append(entries, e2)
		}
		for _, x := range entries {
			ph, pidx, pk, pb = append(ph, x.HouseID), append(pidx, int64(x.Idx)), append(pk, x.Kind), append(pb, string(x.Body))
			pat, pprev, phash = append(pat, x.CreatedAt.Format(time.RFC3339Nano)), append(pprev, x.PrevHash), append(phash, x.Hash)
		}
	}
	_, err = d.Exec(`INSERT INTO passport_entries (house_id, idx, kind, body, created_at, prev_hash, hash)
SELECT * FROM unnest($1::text[], $2::int[], $3::text[], $4::jsonb[], $5::timestamptz[], $6::text[], $7::text[])
ON CONFLICT DO NOTHING`, pq.Array(ph), pq.Array(pidx), pq.Array(pk), pq.Array(pb), pq.Array(pat), pq.Array(pprev), pq.Array(phash))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("passport entries: %d", len(ph))
}

func techniques(h fleet.House) []string {
	if h.IsControl {
		return []string{"fired brick", "RCC flat roof"}
	}
	return []string{"chang ghar stilts", "bhunga rounded plan", "bamboo ring beams", "jaali ventilation", "rainwater tank"}
}

func cert(h fleet.House) string {
	if h.IsControl {
		return ""
	}
	return "BMTPC PACS (applied)"
}
