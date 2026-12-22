// Package cli holds small helpers shared by the commands.
package cli

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/kestrel"
)

// Env returns the environment variable or a default.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// SignalContext is cancelled on SIGINT or SIGTERM.
func SignalContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-ch
		log.Printf("shutting down")
		cancel()
	}()
	return ctx
}

// Topics used on Kestrel.
const (
	TopicTelemetry = "telemetry"
	TopicAlerts    = "alerts"
)

// EnsureTopics creates the topics, retrying until Kestrel is up.
func EnsureTopics(ctx context.Context, c *kestrel.Client, telemetryParts, alertParts uint32) error {
	for {
		err := c.CreateTopic(TopicTelemetry, telemetryParts)
		if err == nil {
			err = c.CreateTopic(TopicAlerts, alertParts)
		}
		if err == nil {
			return nil
		}
		log.Printf("waiting for kestrel at %s: %v", c.Addr(), err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Partitions parses "0-5,8" or "all"; with "all" it asks the broker.
func Partitions(ctx context.Context, spec string, c *kestrel.Client, topic string) ([]uint32, error) {
	if spec == "" || spec == "all" {
		for {
			md, err := c.Metadata()
			if err == nil {
				if n, ok := md[topic]; ok && n > 0 {
					out := make([]uint32, n)
					for i := range out {
						out[i] = uint32(i)
					}
					return out, nil
				}
				err = fmt.Errorf("topic %s not created yet", topic)
			}
			log.Printf("waiting for topic %s: %v", topic, err)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second):
			}
		}
	}
	var out []uint32
	for _, part := range strings.Split(spec, ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := strconv.Atoi(strings.TrimSpace(lo))
		if err != nil {
			return nil, err
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(strings.TrimSpace(hi)); err != nil {
				return nil, err
			}
		}
		for i := a; i <= b; i++ {
			out = append(out, uint32(i))
		}
	}
	return out, nil
}

// Backoff sleeps for an exponentially growing delay (capped), honouring ctx.
type Backoff struct {
	Min, Max time.Duration
	cur      time.Duration
}

func (b *Backoff) Sleep(ctx context.Context) bool {
	if b.cur == 0 {
		b.cur = b.Min
	} else {
		b.cur *= 2
		if b.cur > b.Max {
			b.cur = b.Max
		}
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(b.cur):
		return true
	}
}

func (b *Backoff) Reset() { b.cur = 0 }
