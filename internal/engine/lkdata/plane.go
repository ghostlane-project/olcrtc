package lkdata

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
	"github.com/openlibrecommunity/olcrtc/internal/relaywin"
)

// Plane is the data half of one connection attempt: its channels, its roster
// and its relay windows. A reconnect replaces it wholesale.
type Plane struct {
	done chan struct{}

	// bySID, onDepart and onArrive come from the Config of the lanes that
	// made the plane.
	bySID              bool
	onDepart, onArrive func(key string)

	// local is this participant's own key.
	local atomic.Pointer[string]

	subRel, subLossy atomic.Pointer[webrtc.DataChannel]
	pubRel, pubLossy atomic.Pointer[webrtc.DataChannel]

	// peersMu owns peers, the map the room's frames maintain for everyone
	// else in it: identity -> sid, or with bySID sid -> identity. It is a
	// read-write lock because the reads outnumber the writes by the packet:
	// every relayed packet asks whether it is from someone the roster
	// already names (NotePeer), and almost every one of them is. left is
	// every key the room has reported gone during this attempt: the SFU
	// hands every connection fresh participant ids, so one that has left
	// never comes back under this attempt, and what still arrives from it -
	// a slow leg delivers a participant's last frames long after the room
	// has reported it gone - does not put it back in the roster. names maps
	// a peer id back to its key and named a key to its peer id, so that an
	// alias is computed once and not once a packet.
	peersMu sync.RWMutex
	peers   map[string]string
	left    map[string]struct{}
	names   map[string]string
	named   map[string]string

	// confirmed is the one remote key the tunnel handshake has
	// authenticated, and it belongs to this connection attempt: the SFU
	// hands every connection fresh participant ids, so a rejoin starts
	// without a binding. See Lanes.ConfirmPeer.
	confirmed atomic.Pointer[string]

	// windowMu owns window, the channel a sender parked on the reliable
	// publisher lane waits on. It is closed and replaced every time the lane
	// drains back under its mark, which is how one drain releases all of
	// them. See Lanes.awaitSendWindow.
	windowMu sync.Mutex
	window   chan struct{}

	// lossyDrops counts the datagrams this attempt threw away because the
	// lossy lane, or their destination's relay window, was over its budget.
	lossyDrops atomic.Uint64

	// win is the relay window toward every destination this attempt sends
	// to, and relayMu owns relayPeers, what the window's wire knows of each
	// of them (relaySeq numbers them for the log). All of it belongs to the
	// attempt: the SFU hands every connection fresh participant ids, so a
	// window kept under the last attempt's names nobody under this one. See
	// window.go.
	win        *relaywin.Windows
	relayMu    sync.Mutex
	relayPeers map[string]*relayPeer
	relaySeq   int
}

// NewPlane returns the plane of one attempt, its relay window paced by
// timing. It keys members by identity; Lanes.NewPlane makes one that follows
// the lanes' Config.
func NewPlane(timing relaywin.Timing) *Plane {
	return &Plane{
		done:       make(chan struct{}),
		peers:      make(map[string]string),
		left:       make(map[string]struct{}),
		names:      make(map[string]string),
		named:      make(map[string]string),
		window:     make(chan struct{}),
		win:        relaywin.New(timing),
		relayPeers: make(map[string]*relayPeer),
	}
}

// Signal is the channel End closes, for an engine whose attempt and its
// plane end on one signal. Closing it ends the plane for every later send,
// but only End drops the relay windows.
func (p *Plane) Signal() chan struct{} { return p.done }

// End ends the plane: every waiter wakes, and a later send sees it gone.
//
// Every relay window goes with it, which wakes a sender held on one: it
// finds the plane gone.
func (p *Plane) End() {
	engine.CloseSignal(p.done)
	p.win.ResetAll()
}

// Done reports whether the plane has ended.
func (p *Plane) Done() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// SetLocal records this participant's own key.
func (p *Plane) SetLocal(identity string) { p.local.Store(&identity) }

// Local is this participant's own key, empty until SetLocal.
func (p *Plane) Local() string { return loadString(&p.local) }

// Confirmed is the key the tunnel handshake bound this attempt to, or "".
func (p *Plane) Confirmed() string { return loadString(&p.confirmed) }

// Windows is the plane's relay windows.
func (p *Plane) Windows() *relaywin.Windows { return p.win }

// LossyDrops is how many datagrams the plane has dropped.
func (p *Plane) LossyDrops() uint64 { return p.lossyDrops.Load() }

// Publisher is the publisher channel of one lane, nil until wired.
func (p *Plane) Publisher(reliable bool) *webrtc.DataChannel {
	if reliable {
		return p.pubRel.Load()
	}
	return p.pubLossy.Load()
}

// RemoteIdentities is everyone else the room has reported, sorted so a
// caller sees a stable list.
func (p *Plane) RemoteIdentities() []string {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	out := make([]string, 0, len(p.peers))
	for key := range p.peers {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

// ApplyParticipants folds one roster - the list a join answers with, or an
// update - into the map: a participant that has left is dropped, and this
// session is never its own peer. A participant that has left takes its relay
// window with it, and a roster that names it again later is stale: it stays
// gone.
//
// With bySID an identity listed under a new sid first departs the old one:
// the service may never report it gone.
func (p *Plane) ApplyParticipants(list []Participant) {
	local := p.Local()
	var gone, departed, arrived []string
	p.peersMu.Lock()
	for _, peer := range list {
		key, value := peer.Identity, peer.SID
		if p.bySID {
			key, value = peer.SID, peer.Identity
		}
		if key == "" || peer.Identity == "" || key == local {
			continue
		}
		if peer.State == StateDisconnected {
			if p.departLocked(key) {
				departed = append(departed, key)
			}
			gone = append(gone, key)
			continue
		}
		if _, was := p.left[key]; was {
			continue
		}
		old := p.supersedeLocked(key, value)
		gone, departed = append(gone, old...), append(departed, old...)
		if _, known := p.peers[key]; !known {
			arrived = append(arrived, key)
		}
		p.peers[key] = value
	}
	p.peersMu.Unlock()
	p.afterDeparture(gone, departed)
	p.afterArrival(arrived)
}

// supersedeLocked departs every other sid the roster holds under identity,
// and returns them. Called with peersMu held for writing.
func (p *Plane) supersedeLocked(sid, identity string) []string {
	if !p.bySID {
		return nil
	}
	var old []string
	for other, held := range p.peers {
		if held == identity && other != sid {
			old = append(old, other)
		}
	}
	for _, key := range old {
		p.departLocked(key)
	}
	return old
}

// afterDeparture ends the relay windows of gone and tells the engine of
// those that had not departed before.
func (p *Plane) afterDeparture(gone, departed []string) {
	for _, key := range gone {
		p.forgetRelayPeer(key)
	}
	if p.onDepart == nil {
		return
	}
	for _, key := range departed {
		p.onDepart(key)
	}
}

// afterArrival tells the engine of those the roster has just gained.
func (p *Plane) afterArrival(arrived []string) {
	if p.onArrive == nil {
		return
	}
	for _, key := range arrived {
		p.onArrive(key)
	}
}

// Depart takes one participant out of the roster for the rest of the
// attempt, on the room's word that it has left, and ends its relay window.
func (p *Plane) Depart(identity string) {
	p.peersMu.Lock()
	var departed []string
	if p.departLocked(identity) {
		departed = []string{identity}
	}
	p.peersMu.Unlock()
	p.afterDeparture([]string{identity}, departed)
}

// departLocked takes key out of the roster for good, and reports whether it
// had not left before. Called with peersMu held for writing.
func (p *Plane) departLocked(key string) bool {
	_, was := p.left[key]
	delete(p.peers, key)
	p.left[key] = struct{}{}
	return !was
}

// NotePeer records a sender the roster has not named yet, so the first
// packet from a participant counts as that participant appearing. The roster
// update that follows fills in the rest, and the one that reports it gone
// removes it again. A participant the room has reported gone is not recorded
// again: its last frames can arrive long after it left.
func (p *Plane) NotePeer(identity string) { p.note(identity, "") }

// note is NotePeer with the value the roster keeps under key.
//
// Every relayed packet comes through here, and after the first one from a
// participant there is nothing left to record: that case takes the read lock
// and leaves, so a session carrying traffic does not serialise its packets
// behind a map it is not changing. So does a packet from one that has left.
func (p *Plane) note(key, value string) {
	if key == "" || key == p.Local() {
		return
	}
	p.peersMu.RLock()
	_, known := p.peers[key]
	_, gone := p.left[key]
	p.peersMu.RUnlock()
	if known || gone {
		return
	}
	old, added := p.add(key, value)
	p.afterDeparture(old, old)
	if added {
		p.afterArrival([]string{key})
	}
}

// add enters key into the roster unless it is there or has left, and returns
// the sids of the same identity it retired, as ApplyParticipants does, and
// whether it entered key.
func (p *Plane) add(key, value string) ([]string, bool) {
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	// Between the two locks the roster may have learned this key, with what
	// an update carries, or lost it; the check is made again rather than
	// overwriting the one or bringing back the other.
	_, known := p.peers[key]
	_, gone := p.left[key]
	if known || gone {
		return nil, false
	}
	var old []string
	if value != "" {
		old = p.supersedeLocked(key, value)
	}
	p.peers[key] = value
	return old, true
}

// InRoom reports whether the roster names identity. Every payload a confirmed
// client sends to the room asks it, so it reads the map under the read lock
// and builds nothing.
func (p *Plane) InRoom(identity string) bool {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	_, ok := p.peers[identity]
	return ok
}

// hasRemote reports whether anyone else is in the room, without building the
// list: WaitForPeer asks on a poll.
func (p *Plane) hasRemote() bool {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	return len(p.peers) > 0
}

// hasLeft reports whether the room has reported key gone during this
// attempt.
func (p *Plane) hasLeft(key string) bool {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	_, gone := p.left[key]
	return gone
}

// held is the value the roster keeps under key: with bySID, the identity a
// packet to it is addressed to.
func (p *Plane) held(key string) (string, bool) {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	value, ok := p.peers[key]
	return value, ok
}

// sidOf is the sid the roster holds for identity, or "".
func (p *Plane) sidOf(identity string) string {
	p.peersMu.RLock()
	defer p.peersMu.RUnlock()
	for sid, held := range p.peers {
		if held == identity {
			return sid
		}
	}
	return ""
}

// nameFor is the peer id of key, computed by nameOf the first time.
//
// ai-generated: nameFor.
func (p *Plane) nameFor(key string, nameOf func(string) string) string {
	p.peersMu.RLock()
	name, known := p.named[key]
	p.peersMu.RUnlock()
	if known {
		return name
	}
	name = nameOf(key)
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	p.named[key], p.names[name] = name, key
	return name
}

// keyOf is the key the peer id name stands for, among every key this attempt
// has had in its roster.
func (p *Plane) keyOf(name string, nameOf func(string) string) (string, bool) {
	// Every send asks: a name already known takes the read lock only.
	p.peersMu.RLock()
	known, ok := p.names[name]
	p.peersMu.RUnlock()
	if ok {
		return known, true
	}
	p.peersMu.Lock()
	defer p.peersMu.Unlock()
	if key, ok := p.names[name]; ok {
		return key, true
	}
	for key := range p.peers {
		if nameOf(key) == name {
			p.names[name] = key
			return key, true
		}
	}
	for key := range p.left {
		if nameOf(key) == name {
			p.names[name] = key
			return key, true
		}
	}
	return "", false
}

// sendWindow is the channel that is closed the next time the reliable lane
// drains back under its high-water mark.
func (p *Plane) sendWindow() <-chan struct{} {
	p.windowMu.Lock()
	defer p.windowMu.Unlock()
	return p.window
}

// openSendWindow releases every sender parked on the reliable lane and arms
// the next wait. pion calls it from its own goroutine, once per crossing.
func (p *Plane) openSendWindow() {
	p.windowMu.Lock()
	defer p.windowMu.Unlock()
	close(p.window)
	p.window = make(chan struct{})
}

// dropLossy records one datagram thrown away because the lossy lane, or its
// destination's relay window, was over its budget, and says so every so
// often: a lane that is dropping is worth a line in the log, one per packet
// is not.
func (p *Plane) dropLossy(prefix string) {
	if dropped := p.lossyDrops.Add(1); dropped%lossyDropLogEvery == 1 {
		logger.Debugf("%s: the lossy lane or a relay window is over its budget, %d datagrams dropped", prefix, dropped)
	}
}

// forgetRelayPeer ends the window toward key and everything this attempt
// knew of it: the participant left, or a client's binding to it was dropped
// or moved. A send held on the window is refused, and a window kept for key
// later starts over, off until it speaks the window again.
func (p *Plane) forgetRelayPeer(key string) {
	p.win.Reset(key)
	p.relayMu.Lock()
	defer p.relayMu.Unlock()
	delete(p.relayPeers, key)
}

// relayPeer is what the window's wire knows of one peer: whether it speaks
// the window, and what the debug log reports of it. The log names a peer by
// the order this attempt met it in, never by its identity.
type relayPeer struct {
	ordinal int
	speaks  bool
	// marks is the send time of each mark still in flight, oldest first,
	// which an echo is timed against.
	marks []markStamp
	rtt   time.Duration
	// since, echoed and delivered measure the delivery rate: the bytes
	// echoed since since, counted from echoed.
	since     time.Time
	echoed    uint64
	delivered uint64
}

type markStamp struct {
	counter uint64
	at      time.Time
}

// relayPeerLocked is key's entry, made on first use. Called with relayMu
// held.
func (p *Plane) relayPeerLocked(key string) *relayPeer {
	peer := p.relayPeers[key]
	if peer == nil {
		p.relaySeq++
		peer = &relayPeer{ordinal: p.relaySeq}
		p.relayPeers[key] = peer
	}
	return peer
}

// noteSpeaker records that key has sent a window frame, and reports whether
// this is the first.
func (p *Plane) noteSpeaker(prefix, key string) bool {
	p.relayMu.Lock()
	defer p.relayMu.Unlock()
	peer := p.relayPeerLocked(key)
	if peer.speaks {
		return false
	}
	peer.speaks = true
	logger.Debugf("%s: peer %d speaks the relay window", prefix, peer.ordinal)
	return true
}

// Marks reports whether this session marks key: the server it confirmed, or
// a peer that has spoken the window.
func (p *Plane) Marks(key string) bool {
	if key == p.Confirmed() {
		return true
	}
	p.relayMu.Lock()
	defer p.relayMu.Unlock()
	peer := p.relayPeers[key]
	return peer != nil && peer.speaks
}

// noteMark keeps the send time of a mark to key, for the echo that answers
// it. Only so many are kept: a destination that never echoes does not grow
// the list.
func (p *Plane) noteMark(key string, counter uint64, now time.Time) {
	p.relayMu.Lock()
	defer p.relayMu.Unlock()
	peer := p.relayPeerLocked(key)
	if len(peer.marks) >= windowMarksKept {
		peer.marks = peer.marks[1:]
	}
	peer.marks = append(peer.marks, markStamp{counter: counter, at: now})
}

// noteEcho takes an echo that moved key's window to counter into what the
// debug log reports: the round trip of the mark it answers and, every
// windowReportEvery, the rate the destination has taken bytes off the relay
// at and the size the window has taken for it. That rate is the leg's, which
// is what a red gate cell is judged by.
func (p *Plane) noteEcho(prefix, key string, counter uint64, turnedOn bool, now time.Time) {
	size := p.win.Size(key)
	p.relayMu.Lock()
	defer p.relayMu.Unlock()
	peer := p.relayPeerLocked(key)
	if turnedOn {
		logger.Debugf("%s: peer %d echoes marks - relay window on", prefix, peer.ordinal)
	}
	answered := 0
	for answered < len(peer.marks) && peer.marks[answered].counter <= counter {
		if peer.marks[answered].counter == counter {
			peer.rtt = now.Sub(peer.marks[answered].at)
		}
		answered++
	}
	peer.marks = peer.marks[answered:]
	if peer.since.IsZero() {
		peer.since, peer.echoed = now, counter
		return
	}
	peer.delivered += counter - peer.echoed
	peer.echoed = counter
	if elapsed := now.Sub(peer.since); elapsed >= windowReportEvery {
		logger.Debugf("%s: relay window to peer %d: %.1f kB/s delivered, echo rtt %s, window %d KiB",
			prefix, peer.ordinal, float64(peer.delivered)/elapsed.Seconds()/1000,
			peer.rtt.Round(time.Millisecond), size>>10)
		peer.since, peer.delivered = now, 0
	}
}

func loadString(p *atomic.Pointer[string]) string {
	if v := p.Load(); v != nil {
		return *v
	}
	return ""
}
