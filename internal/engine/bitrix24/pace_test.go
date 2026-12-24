package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/engine"
)

func TestBackoffDoublesToSixtyAndResetsAfterFiveMinutesJoined(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.August, 11, 12, 0, 0, 0, time.UTC)
	p := &pace{now: func() time.Time { return now }}
	got := make([]time.Duration, 0, 8)
	for range 8 {
		got = append(got, p.wait(0))
	}
	const s = time.Second
	want := []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s}
	if !slices.Equal(got, want) {
		t.Fatalf("waits = %v", got)
	}
	p.joined()
	now = now.Add(5*time.Minute - time.Second)
	p.begin()
	if w := p.wait(0); w != time.Minute {
		t.Fatalf("after 4m59s joined: %s", w)
	}
	p.joined()
	now = now.Add(5 * time.Minute)
	p.begin()
	if w := p.wait(0); w != time.Second {
		t.Fatalf("after 5m joined: %s", w)
	}
}

// fakeClock makes the guest's wait take no time.
type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func (c *fakeClock) use(e *end) {
	c.now = e.born.Add(time.Minute)
	e.now = func() time.Time {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.now
	}
	e.sleep = func(_ context.Context, d time.Duration) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.now = c.now.Add(d)
		c.waits = append(c.waits, d)
		return nil
	}
}

func (c *fakeClock) slept() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.waits)
}

// noHost answers ErrNoHost the first n times.
func noHost(identity string, n int32) func() (engine.Credentials, error) {
	var calls atomic.Int32
	return func() (engine.Credentials, error) {
		if calls.Add(1) <= n {
			return engine.Credentials{}, authbx.ErrNoHost
		}
		return creds(identity, "a", fakeMediaURL), nil
	}
}

func threes(n int) []time.Duration {
	return slices.Repeat([]time.Duration{3 * time.Second}, n)
}

func TestAGuestWaitsForTheHostEveryThreeSeconds(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e := newEnd(t, f, guest(0), "a")
	e.connect()
	clock := &fakeClock{}
	clock.use(e)
	var rejoined atomic.Int32
	e.SetReconnectCallback(func() { rejoined.Add(1) })
	e.onRefresh(noHost(guest(0), 5))
	e.watch()
	e.Reconnect("test")
	eventually(t, "a rejoin", func() bool { return rejoined.Load() == 1 })
	if !slices.Equal(clock.slept(), threes(5)) || e.refreshes.Load() != 6 || e.pace.count() != 0 {
		t.Fatalf("waits %v, %d refreshes, %d counted failures", clock.slept(), e.refreshes.Load(), e.pace.count())
	}
}

func TestAGuestGivesUpOnAHostAfterAMinute(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	for identity, tries := range map[string]int32{guest(0): 21, hostIdentity: 1} {
		e := newEnd(t, f, identity, "a")
		clock := &fakeClock{}
		clock.use(e)
		e.onRefresh(noHost(identity, 1000))
		if err := e.Connect(context.Background()); !errors.Is(err, authbx.ErrNoHost) {
			t.Fatalf("%s: %v", identity, err)
		}
		if n := e.refreshes.Load(); n != tries || !slices.Equal(clock.slept(), threes(int(tries)-1)) {
			t.Fatalf("%s: %d tries, waits %v", identity, n, clock.slept())
		}
	}
}
