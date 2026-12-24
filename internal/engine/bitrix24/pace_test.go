package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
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

// fakeClock makes the pace's waits take no time.
type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func (c *fakeClock) use(e *end) {
	c.now = e.born.Add(time.Second)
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

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) slept() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.waits)
}
