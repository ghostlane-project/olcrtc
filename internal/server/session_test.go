package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"
	"time"

	cryptopkg "github.com/openlibrecommunity/olcrtc/internal/crypto"
	"github.com/openlibrecommunity/olcrtc/internal/handshake"
)

var errHelloTaken = errors.New("hello taken")

// helloTaker keeps the hello a client writes and answers nothing.
type helloTaker struct{ frame []byte }

func (h *helloTaker) Write(p []byte) (int, error) {
	h.frame = bytes.Clone(p)
	return len(p), nil
}

func (*helloTaker) Read([]byte) (int, error) { return 0, errHelloTaken }

// returningFrames is the first record of a client that comes back with
// nothing but the room key, on a link that gathers small frames: its stream
// open and its hello together.
func returningFrames(t *testing.T) []byte {
	t.Helper()
	var hello helloTaker
	if _, err := handshake.Dial(&hello, handshake.Offer{DeviceID: "again"}); !errors.Is(err, errHelloTaken) {
		t.Fatalf("Dial() error = %v", err)
	}
	header := func(cmd byte, size int) []byte {
		out := []byte{2, cmd}
		out = binary.LittleEndian.AppendUint16(out, uint16(size)) //nolint:gosec // a hello is short
		return binary.LittleEndian.AppendUint32(out, 3)
	}
	return append(append(header(0, 0), header(2, len(hello.frame))...), hello.frame...)
}

// A client whose process was killed is back with one record that opens a
// stream and carries its hello. The new session is on the key that record
// opened under, so the welcome offers keys, is proven, and is metered under
// that key, with no other record to wait for.
func TestAClientBackWithoutItsKeysIsAnsweredFromItsFirstRecord(t *testing.T) {
	rig := newReloadRig(t, ringPSKA, ringPSKB)
	rig.s.identity = ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	_, peer := rig.join(t, "peer", ringPSKB)
	keys, err := cryptopkg.NewKeySet([]byte(ringPSKB), cryptopkg.Client)
	if err != nil {
		t.Fatal(err)
	}
	welcomes := make(chan handshake.Welcome, 1)
	link, ok := rig.s.ln.(*relayLinkStub)
	if !ok {
		t.Fatal("not the relay link")
	}
	link.mu.Lock()
	link.toPeer = func(_ string, data []byte) {
		plaintext, openErr := keys.Open(data, []byte("olcrtc/muxconn/v2/data"))
		at := bytes.IndexByte(plaintext, '{')
		var w handshake.Welcome
		if openErr == nil && at >= 0 && json.Unmarshal(plaintext[at:], &w) == nil {
			welcomes <- w
		}
	}
	link.mu.Unlock()

	if !rig.s.peerClientLeft("peer", peer.group) {
		t.Fatal("the peer's session was not ended")
	}
	rig.s.pushPeer("peer", peer.group, false, returningFrames(t))
	select {
	case w := <-welcomes:
		if w.Eph == "" || w.Proof == "" {
			t.Fatalf("the welcome offers no keys: %+v", w)
		}
		next := lookupPeer(rig.s, "peer")
		if next == nil || next == peer {
			t.Fatal("no session of its own")
		}
		waitPeerControl(t, next)
		if got, want := meteredKey(rig.s.meter, w.SessionID), keyIDOfPSK(t, ringPSKB); got != want {
			t.Fatalf("the session is metered under %q, want %q", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no welcome")
	}
}

// The same on a server that serves one link.
func TestALinkClientBackWithoutItsKeysKeepsItsKey(t *testing.T) {
	rig := newLinkRigOn(t, &linkStub{}, ringOfPSKs(t, ringPSKA, ringPSKB))
	pairSingleton(t, rig.srv, ringPSKB)
	left := singletonGroup(rig.srv)
	if !rig.srv.linkLeft(context.Background(), left) {
		t.Fatal("the session was not replaced")
	}
	rig.srv.pushLink(left, false, returningFrames(t))
	next := singletonGroup(rig.srv)
	if got, want := next.KeyID(), keyIDOfPSK(t, ringPSKB); next == left || got != want {
		t.Fatalf("the new session is on key %q, want %q", got, want)
	}
}
