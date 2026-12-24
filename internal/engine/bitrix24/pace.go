package bitrix24

// ai-generated: the whole file.

import (
	"sync"
	"time"
)

const (
	paceFirst = time.Second
	paceMax   = time.Minute
	// heldFor is how long a join has to hold for the pace to start over.
	heldFor = 5 * time.Minute
)

// pace spaces failed rejoins, doubling from a second to a minute.
type pace struct {
	now func() time.Time

	mu       sync.Mutex
	failures int
	joinedAt time.Time
}

// begin is the start of a rejoin: after a join that held, the count starts
// over.
func (p *pace) begin() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.joinedAt.IsZero() && p.now().Sub(p.joinedAt) >= heldFor {
		p.failures = 0
	}
	p.joinedAt = time.Time{}
}

func (p *pace) joined() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.joinedAt = p.now()
}

// wait counts one failure and returns how long to wait after it. The count is
// the pace's own, not the reconnector's, which starts over at every success.
func (p *pace) wait(int) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures++
	d := paceFirst
	for i := 1; i < p.failures && d < paceMax; i++ {
		d *= 2
	}
	return min(d, paceMax)
}

func (p *pace) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failures
}
