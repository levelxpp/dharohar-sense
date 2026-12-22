package mqtt

import (
	"net"
	"sync"
	"testing"
	"time"
)

func TestMatch(t *testing.T) {
	cases := []struct {
		f, t string
		ok   bool
	}{
		{"a/b", "a/b", true},
		{"a/+", "a/b", true},
		{"a/+", "a/b/c", false},
		{"a/#", "a/b/c", true},
		{"a/#", "a", true},
		{"#", "x/y", true},
		{"dharohar/+/+/+/telemetry", "dharohar/AS/V1/H1/telemetry", true},
		{"dharohar/+/+/+/telemetry", "dharohar/AS/V1/H1/status", false},
		{"a/b", "a/c", false},
	}
	for _, c := range cases {
		if Match(c.f, c.t) != c.ok {
			t.Errorf("Match(%q,%q) != %v", c.f, c.t, c.ok)
		}
	}
}

func startBroker(t *testing.T, cfg BrokerConfig) (string, *Broker) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := NewBroker(cfg)
	go b.Serve(ln)
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String(), b
}

// A persistent subscriber that disconnects without acking gets the messages again.
func TestPersistentSessionRedelivery(t *testing.T) {
	addr, _ := startBroker(t, BrokerConfig{})
	var mu sync.Mutex
	got := map[string]int{}
	sub, err := Connect(Options{Addr: addr, ClientID: "gw", OnMessage: func(m *Message) {
		mu.Lock()
		got[string(m.Payload)]++
		mu.Unlock()
		// never ack
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(1, "t/#"); err != nil {
		t.Fatal(err)
	}
	pub, err := Connect(Options{Addr: addr, ClientID: "dev", CleanSession: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"1", "2", "3"} {
		if err := pub.Publish("t/x", []byte(s), 1); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 3 })
	sub.Close()

	// Publish one more while the subscriber is away; it must be queued.
	if err := pub.Publish("t/x", []byte("4"), 1); err != nil {
		t.Fatal(err)
	}
	acked := map[string]bool{}
	sub2, err := Connect(Options{Addr: addr, ClientID: "gw", OnMessage: func(m *Message) {
		mu.Lock()
		acked[string(m.Payload)] = true
		mu.Unlock()
		m.Ack()
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !sub2.SessionPresent {
		t.Fatal("expected session present")
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(acked) == 4 })
	sub2.Close()
	pub.Close()
}

// A full subscriber queue delays the publisher's PUBACK instead of dropping data.
func TestBackpressure(t *testing.T) {
	addr, b := startBroker(t, BrokerConfig{MaxQueued: 5, MaxInflight: 5})
	sub, _ := Connect(Options{Addr: addr, ClientID: "slow", OnMessage: func(m *Message) {}})
	if err := sub.Subscribe(1, "#"); err != nil {
		t.Fatal(err)
	}
	pub, _ := Connect(Options{Addr: addr, ClientID: "p", CleanSession: true, MaxInflight: 100})
	var results []<-chan error
	for i := 0; i < 20; i++ {
		results = append(results, pub.PublishAsync("x", []byte("m"), 1, false))
	}
	time.Sleep(300 * time.Millisecond)
	done := 0
	for _, r := range results {
		select {
		case <-r:
			done++
		default:
		}
	}
	if done >= 20 {
		t.Fatalf("expected publisher to be blocked, %d acked", done)
	}
	if q := b.QueueDepth(); q > 5 {
		t.Fatalf("queue %d exceeds cap", q)
	}
	sub.Close()
	pub.Close()
}

func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
