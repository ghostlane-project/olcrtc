package muxconn

// The session keys of a pin group. A handshake that agreed on a session
// (handshake/session.go) gives the group a second key set: a server offers
// it before it writes its welcome and takes it into use when the client's
// first record under it arrives, a client takes it into use as soon as it
// has read the welcome. From then on the group seals under it, and opens
// under it first.
//
// Each lane (data, control, datagram) closes to the room key on its own,
// once a record under the session keys has opened on it, so that somebody
// else who holds the room key cannot put a record into the session. A stream
// open under the room key is refused on every lane from the switch on: only a
// session agreed anew starts over or ends a running one.
//
// A client that has really come back, under the same transport identity, with
// the room key again, says so with a farewell: one record under the keys it
// is leaving, which nobody else can make. One that lost them, a process that
// was killed, is believed once the session has been silent for returnQuiet.
// Either way the server is told (SetLeftHandler) and builds a new session.

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/crypto"
)

const (
	// maxOffered bounds the key sets a group holds ready for hellos it has
	// answered; the client settles on one, the first it seals under.
	maxOffered = 8
	// returnQuiet is how long a session must have been silent under its own
	// keys before a stream open under the room key is read as its client
	// back without them. It is longer than a live client is ever silent
	// (smux keepalive and control pings every ten seconds), and short enough
	// that a restarted client is served within its first handshake window
	// (handshake.DefaultTimeout, a hello every two seconds).
	returnQuiet = 12 * time.Second
)

// The lanes, by their AAD. Anything that is not a smux lane is the datagram
// lane.
const (
	laneData uint32 = 1 << iota
	laneControl
	laneDatagram
)

// farewell is the whole of the record a client sends under the keys it is
// leaving. A switch marker is a record with nothing in it. Neither is a smux
// frame, which is eight bytes at least.
var farewell = []byte{0} //nolint:gochecknoglobals // a constant in all but the language

// errRoomKeyRefused is a record under the room key that a switched group does
// not take. It reads as an authentication failure, which it is.
var errRoomKeyRefused = fmt.Errorf("room key record after the switch: %w", crypto.ErrAuthentication)

// recordKind is what an opened record turned out to be.
type recordKind uint8

const (
	recordData   recordKind = iota // bytes for the stream or the datagram relay
	recordMarker                   // the peer has switched: nothing to deliver
	recordLeft                     // the peer has left this session
	recordBack                     // the peer is back without it: the record is the next session's
)

// agreement is the session half of a PinGroup.
type agreement struct {
	session  atomic.Pointer[crypto.KeySet]
	offering atomic.Bool
	closed   atomic.Uint32 // lanes that take no room key any more
	heard    atomic.Int64  // when a record last opened under the session keys
	answers  atomic.Bool   // this end offered: its conns answer the peer's marker
	left     atomic.Bool   // the left handler has been told
	server   atomic.Bool   // there is a left handler
	mu       sync.Mutex
	offered  []*crypto.KeySet
	onLeft   func(control bool, frames []byte)
}

func laneOf(aad []byte) uint32 {
	switch string(aad) {
	case dataRecordAAD:
		return laneData
	case controlRecordAAD:
		return laneControl
	default:
		return laneDatagram
	}
}

func (g *PinGroup) clock() time.Time {
	if g.now != nil {
		return g.now()
	}
	return time.Now()
}

// Offer holds keys ready for a session whose welcome is about to be written,
// and reports whether it does. A group that has already switched takes no
// other.
func (g *PinGroup) Offer(keys *crypto.KeySet) bool {
	a := &g.agreed
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.session.Load() != nil {
		return false
	}
	if len(a.offered) >= maxOffered {
		a.offered = append(a.offered[:0], a.offered[1:]...)
	}
	a.offered = append(a.offered, keys)
	a.answers.Store(true)
	a.offering.Store(true)
	return true
}

// Adopt switches the group to keys, the client's side of the switch: it
// seals under them from now on.
func (g *PinGroup) Adopt(keys *crypto.KeySet) {
	g.agreed.mu.Lock()
	defer g.agreed.mu.Unlock()
	g.switchLocked(keys)
}

func (g *PinGroup) switchLocked(keys *crypto.KeySet) {
	a := &g.agreed
	a.heard.Store(g.clock().UnixNano())
	a.closed.Or(laneDatagram) // no datagram goes before a session is up
	a.session.Store(keys)
	a.offering.Store(false)
	a.offered = nil
}

// Switched reports whether the group seals under session keys.
func (g *PinGroup) Switched() bool { return g.agreed.session.Load() != nil }

// SetLeftHandler sets what is called, once, when the peer of a switched
// group has left its session. It runs on the goroutine that delivered the
// record, so that the peer's next record finds the new session. After a
// farewell frames is nil. A client that is back without its keys announced it
// with frames, which the handler gives to the new session (PushOpened; the
// record is spent in the replay window), on the control conn when control is
// set. They are the caller's only until the handler returns.
func (g *PinGroup) SetLeftHandler(handler func(control bool, frames []byte)) {
	g.agreed.mu.Lock()
	defer g.agreed.mu.Unlock()
	g.agreed.onLeft = handler
	g.agreed.server.Store(handler != nil)
}

// Fresh is a group for a session started over under the same room key: the
// same pin, and nothing agreed yet.
func (g *PinGroup) Fresh() *PinGroup {
	next := NewPinGroupFrom(g.src)
	if entry := g.Pinned(); entry != nil {
		next.pin(entry)
	}
	return next
}

func (g *PinGroup) peerLeft(control bool, frames []byte) {
	g.agreed.mu.Lock()
	handler := g.agreed.onLeft
	g.agreed.mu.Unlock()
	if handler != nil && g.agreed.left.CompareAndSwap(false, true) {
		handler(control, frames)
	}
}

// sendKeys is what the group seals under: the session's keys once it has
// switched, else the pinned room key's; nil while neither is known.
func (g *PinGroup) sendKeys() *crypto.KeySet {
	if keys := g.agreed.session.Load(); keys != nil {
		return keys
	}
	if entry := g.Pinned(); entry != nil {
		return entry.Keys
	}
	return nil
}

// Seal appends one record of the lane aad names to dst, under the keys the
// group sends with now.
func (g *PinGroup) Seal(dst, plaintext, aad []byte) ([]byte, error) {
	keys := g.sendKeys()
	if keys == nil {
		return nil, crypto.ErrNoRingMatch
	}
	return keys.SealInto(dst, plaintext, aad) //nolint:wrapcheck // the key set's own errors
}

// Open authenticates a record that is not part of a stream, a datagram,
// under the group's keys.
func (g *PinGroup) Open(dst, record, aad []byte) ([]byte, error) {
	plaintext, kind, err := g.open(dst, record, aad)
	if err == nil && kind != recordData {
		return nil, errRoomKeyRefused
	}
	return plaintext, err
}

// open is Conn's way in: the session keys first, then the room key.
func (g *PinGroup) open(dst, record, aad []byte) ([]byte, recordKind, error) {
	a := &g.agreed
	lane := laneOf(aad)
	if keys := a.session.Load(); keys != nil {
		plaintext, err := keys.OpenInto(dst, record, aad)
		if err == nil {
			return g.sessionRecord(plaintext, lane)
		}
		if !errors.Is(err, crypto.ErrAuthentication) {
			return nil, recordData, err //nolint:wrapcheck // sorted by the caller
		}
		return g.openLate(dst, record, aad, lane)
	}
	if a.offering.Load() {
		if plaintext, kind, matched, err := g.openOffered(dst, record, aad, lane); matched {
			return plaintext, kind, err
		}
	}
	plaintext, err := g.openRoom(dst, record, aad)
	return plaintext, recordData, err
}

// openOffered tries the key sets held ready; the first a record opens under
// wins and the rest are dropped. Matched is false when none of them does.
func (g *PinGroup) openOffered(dst, record, aad []byte, lane uint32) ([]byte, recordKind, bool, error) {
	a := &g.agreed
	a.mu.Lock()
	defer a.mu.Unlock()
	candidates := a.offered
	if keys := a.session.Load(); keys != nil {
		candidates = []*crypto.KeySet{keys} // another lane switched meanwhile
	}
	for _, keys := range candidates {
		plaintext, err := keys.OpenInto(dst, record, aad)
		if errors.Is(err, crypto.ErrAuthentication) {
			continue
		}
		if err != nil {
			return nil, recordData, true, err //nolint:wrapcheck // sorted by the caller
		}
		if a.session.Load() == nil {
			g.switchLocked(keys)
		}
		plaintext, kind, err := g.sessionRecord(plaintext, lane)
		return plaintext, kind, true, err
	}
	return nil, recordData, false, nil
}

func (g *PinGroup) sessionRecord(plaintext []byte, lane uint32) ([]byte, recordKind, error) {
	a := &g.agreed
	a.heard.Store(g.clock().UnixNano())
	if a.closed.Load()&lane == 0 {
		a.closed.Or(lane)
	}
	switch {
	case len(plaintext) == 0:
		return nil, recordMarker, nil
	case len(plaintext) == len(farewell) && plaintext[0] == farewell[0]:
		return nil, recordLeft, nil
	}
	return plaintext, recordData, nil
}

// openRoom opens under the pinned room key, pairing the group first if it
// has none.
func (g *PinGroup) openRoom(dst, record, aad []byte) ([]byte, error) {
	if entry := g.Pinned(); entry != nil {
		return entry.Keys.OpenInto(dst, record, aad) //nolint:wrapcheck // sorted by the caller
	}
	// Pairing is still open: the first record any ring entry opens becomes
	// the pin for the whole group (data and control).
	// ai-generated: the group tries the ring its source holds now, and pins
	// under the source's lock (ring reload on SIGHUP).
	return g.pair(dst, record, aad)
}

// openLate is a record the session keys of a switched group did not open. On
// a lane that has not closed yet the room key still opens what was sent
// before the peer switched, short of a stream open. A stream open under the
// room key, after returnQuiet without a word under the session's, is the
// peer back without its session keys.
func (g *PinGroup) openLate(dst, record, aad []byte, lane uint32) ([]byte, recordKind, error) {
	a := &g.agreed
	open := a.closed.Load()&lane == 0
	quiet := a.server.Load() && lane != laneDatagram &&
		g.clock().Sub(time.Unix(0, a.heard.Load())) >= returnQuiet
	if !open && !quiet {
		return nil, recordData, errRoomKeyRefused
	}
	plaintext, err := g.openRoom(dst, record, aad)
	if err != nil {
		return nil, recordData, err
	}
	if _, opens := openedStreams(plaintext); opens {
		if quiet {
			return plaintext, recordBack, nil
		}
		return nil, recordData, errRoomKeyRefused
	}
	if !open {
		return nil, recordData, errRoomKeyRefused
	}
	return plaintext, recordData, nil
}
