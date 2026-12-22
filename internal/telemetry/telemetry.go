// Package telemetry defines the reading a Dharohar home sends and how it is checked.
package telemetry

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Reading is one sample from one house. The same JSON travels over MQTT and Kestrel.
type Reading struct {
	HouseID      string    `json:"house_id"`
	Seq          uint64    `json:"seq"` // per-device counter; (house_id, seq) identifies a reading
	TS           time.Time `json:"ts"`  // device clock (event time)
	WaterLevelCM float64   `json:"water_level_cm"`
	IndoorC      float64   `json:"indoor_temp_c"`
	OutdoorC     float64   `json:"outdoor_temp_c"`
	PowerW       float64   `json:"power_w"`
	BatteryPct   int       `json:"battery_pct"`
	FW           string    `json:"fw,omitempty"`

	// Set by the gateway from the MQTT topic and its own clock, never trusted from the device.
	ReceivedAt time.Time `json:"received_at,omitempty"`
	Village    string    `json:"village,omitempty"`
	District   string    `json:"district,omitempty"`
}

// Topic is the MQTT topic a house publishes to.
func Topic(district, village, house string) string {
	return "dharohar/" + district + "/" + village + "/" + house + "/telemetry"
}

// TopicFilter matches every house's telemetry.
const TopicFilter = "dharohar/+/+/+/telemetry"

// ParseTopic extracts district, village and house from a telemetry topic.
func ParseTopic(topic string) (district, village, house string, ok bool) {
	parts := strings.Split(topic, "/")
	if len(parts) != 5 || parts[0] != "dharohar" || parts[4] != "telemetry" || parts[3] == "" {
		return "", "", "", false
	}
	return parts[1], parts[2], parts[3], true
}

// Key identifies a reading for deduplication.
func (r *Reading) Key() string { return fmt.Sprintf("%s#%d", r.HouseID, r.Seq) }

// Decode parses a reading.
func Decode(b []byte) (*Reading, error) {
	var r Reading
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// Physical limits outside which a value is a sensor fault, not a measurement.
var (
	ErrNoHouse   = errors.New("missing house_id")
	ErrNoTime    = errors.New("missing ts")
	ErrFuture    = errors.New("ts more than 10 minutes in the future")
	ErrWater     = errors.New("water_level_cm out of range [0, 500]")
	ErrTemp      = errors.New("temperature out of range [-20, 60]")
	ErrPower     = errors.New("power_w out of range [0, 20000]")
	ErrBattery   = errors.New("battery_pct out of range [0, 100]")
	MaxClockSkew = 10 * time.Minute
)

// Validate checks a reading against physical limits. now is the server time.
func (r *Reading) Validate(now time.Time) error {
	switch {
	case r.HouseID == "":
		return ErrNoHouse
	case r.TS.IsZero():
		return ErrNoTime
	case r.TS.After(now.Add(MaxClockSkew)):
		return ErrFuture
	case r.WaterLevelCM < 0 || r.WaterLevelCM > 500:
		return ErrWater
	case r.IndoorC < -20 || r.IndoorC > 60 || r.OutdoorC < -20 || r.OutdoorC > 60:
		return ErrTemp
	case r.PowerW < 0 || r.PowerW > 20000:
		return ErrPower
	case r.BatteryPct < 0 || r.BatteryPct > 100:
		return ErrBattery
	}
	return nil
}
