// Command mqttd is a small MQTT 3.1.1 broker (QoS 0/1, persistent sessions).
// In production Mosquitto can take its place; the devices and gateway only speak MQTT.
package main

import (
	"flag"
	"log"
	"net"

	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/mqtt"
)

func main() {
	listen := flag.String("listen", cli.Env("MQTT_LISTEN", ":1883"), "address to listen on")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9100"), "metrics address (empty = off)")
	maxQueued := flag.Int("max-queued", 200000, "messages held per session before publishers are blocked")
	maxInflight := flag.Int("max-inflight", 1000, "unacknowledged QoS 1 messages per subscriber")
	flag.Parse()

	b := mqtt.NewBroker(mqtt.BrokerConfig{MaxQueued: *maxQueued, MaxInflight: *maxInflight})
	metrics.NewGauge("mqtt_messages_in_total", "PUBLISH packets received", func() float64 { return float64(b.MsgsIn.Load()) })
	metrics.NewGauge("mqtt_messages_out_total", "PUBLISH packets sent to subscribers", func() float64 { return float64(b.MsgsOut.Load()) })
	metrics.NewGauge("mqtt_connects_total", "CONNECTs accepted", func() float64 { return float64(b.Connects.Load()) })
	metrics.NewGauge("mqtt_sessions", "sessions (connected or persistent)", func() float64 { return float64(b.Sessions()) })
	metrics.NewGauge("mqtt_queued_messages", "messages held for subscribers", func() float64 { return float64(b.QueueDepth()) })
	metrics.Serve(*metricsAddr)

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("mqttd listening on %s", *listen)
	log.Fatal(b.Serve(ln))
}
