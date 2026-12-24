package lkdata

// ai-generated: the whole file.

import (
	"testing"
	"time"
)

func TestAKnownPeerIsNamedOnce(t *testing.T) {
	t.Parallel()
	calls := 0
	r := newRig(t, Config{BySID: true, PeerName: func(key string) string {
		calls++
		return "n-" + key
	}})
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	r.receive(t, "PA_7700771", "7700771", "", []byte("a"))
	r.receive(t, "PA_7700771", "7700771", "", []byte("b"))
	if calls != 1 || len(r.peers) != 2 || r.peers[1] != "n-PA_7700771" {
		t.Fatalf("PeerName called %d times, peers %v", calls, r.peers)
	}
}

func TestANameKnownTakesNoExclusiveLock(t *testing.T) {
	t.Parallel()
	p := NewPlane(DefaultRelayTiming())
	p.names["n-a"] = "a"
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.keyOf("n-a", func(key string) string { return "n-" + key })
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("keyOf waited on the exclusive lock for a name it knows")
	}
}
