package lkdata

// ai-generated: the whole file.

import "testing"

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
