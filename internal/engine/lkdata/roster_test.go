package lkdata

import (
	"testing"
	"time"
)

// TestNotePeerTakesNoExclusiveLockForAPeerItKnows pins the shape of the
// roster lock. Every relayed packet goes through NotePeer, and almost every
// one of them is from a participant the roster already names: taking the
// exclusive lock to find that out put every packet of a session behind
// whoever was reading the roster.
func TestNotePeerTakesNoExclusiveLockForAPeerItKnows(t *testing.T) {
	gen := NewPlane(DefaultRelayTiming())
	gen.ApplyParticipants([]Participant{{SID: "PA_known", Identity: "known", State: "ACTIVE"}})

	gen.peersMu.RLock()
	noted := make(chan struct{})
	go func() {
		gen.NotePeer("known")
		close(noted)
	}()
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	select {
	case <-noted:
		gen.peersMu.RUnlock()
	case <-timeout.C:
		gen.peersMu.RUnlock()
		t.Fatal("NotePeer waited on the exclusive lock for a participant the roster already names")
	}

	// The fast path leaves the roster as it found it: the sid a roster
	// update recorded is not replaced by the empty one a packet carries.
	gen.peersMu.RLock()
	sid := gen.peers["known"]
	gen.peersMu.RUnlock()
	if sid != "PA_known" {
		t.Fatalf("the sid of a known participant is %q after a packet from them", sid)
	}

	// A sender the roster has not named yet still enters it, which is what
	// makes the first packet from a participant count as that participant
	// appearing.
	gen.NotePeer("stranger")
	if peers := gen.RemoteIdentities(); len(peers) != 2 || peers[1] != "stranger" {
		t.Fatalf("roster = %v, want the known participant and the one that just spoke", peers)
	}
}
