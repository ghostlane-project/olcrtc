package lkdata

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// Lanes is the data half of a session's methods, over whichever plane is
// live. An engine embeds it and calls Init before anything else.
type Lanes struct {
	cfg     Config
	current func() *Plane
	closed  func() bool

	// server is the key the last handshake this session completed confirmed.
	// It is kept here and not on the plane, where the binding is: the
	// binding is dropped before every handshake the client retries
	// (ResetPeer) and does not survive a rejoin, and PeerSeen asks about the
	// server across both. See PeerSeen.
	server atomic.Pointer[string]
}

// Init sets the lanes up: current returns the live attempt's plane or nil,
// closed reports whether the session is closed.
func (l *Lanes) Init(cfg Config, current func() *Plane, closed func() bool) {
	if cfg.Timing.Window == 0 {
		cfg.Timing = DefaultRelayTiming()
	}
	l.cfg, l.current, l.closed = cfg, current, closed
}

// NewPlane is a plane that follows the lanes' Config: how members are keyed
// and who is told of departures and arrivals.
func (l *Lanes) NewPlane() *Plane {
	p := NewPlane(l.cfg.Timing)
	p.bySID, p.onDepart, p.onArrive = l.cfg.BySID, l.cfg.OnDepart, l.cfg.OnArrive
	return p
}

// Wire takes one of the attempt's data channels. A publisher channel is the
// send lane; a subscriber channel's messages go to HandlePacket. It arms no
// OnOpen: that is the engine's.
func (l *Lanes) Wire(p *Plane, publisher, reliable bool, dc *webrtc.DataChannel) {
	switch {
	case publisher && reliable:
		p.pubRel.Store(dc)
		// The wake for a sender parked over the high-water mark. The
		// threshold is the mark itself, so the callback fires exactly as the
		// queue falls back through it, which is when a parked sender may
		// write again. pion keeps both until the channel opens and applies
		// them then, so arming them here is enough.
		dc.SetBufferedAmountLowThreshold(BufferHighWaterMark)
		dc.OnBufferedAmountLow(p.openSendWindow)
	case publisher:
		p.pubLossy.Store(dc)
	case reliable:
		p.subRel.Store(dc)
	default:
		p.subLossy.Store(dc)
	}
	if !publisher {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			l.HandlePacket(p, msg.Data)
		})
	}
}

// Send publishes one payload on the reliable lane, to the whole room - or, on
// a client whose confirmed server is still in the room, to that server.
func (l *Lanes) Send(data []byte) error {
	return l.publish(data, "", nil, true)
}

// SendTo publishes one payload on the reliable lane, to a single
// participant. An empty peerID addresses the room, as every engine here
// treats it, and goes where Send does.
func (l *Lanes) SendTo(peerID string, data []byte) error {
	return l.publish(data, "", destinations(peerID), true)
}

// SendDatagram publishes one payload on the lossy lane, to the whole room -
// or, on a client whose confirmed server is still in the room, to that
// server.
// The lane is ordered and never retransmitted - LiveKit's own _lossy
// settings, which the engine creates it with - so a packet that cannot go
// now is worth nothing later: a lane that is not up refuses it, and a lane
// over its budget drops it.
func (l *Lanes) SendDatagram(data []byte) error {
	return l.publish(data, DatagramTopic, nil, false)
}

// SendDatagramTo publishes one payload on the lossy lane, to a single
// participant.
func (l *Lanes) SendDatagramTo(peerID string, data []byte) error {
	return l.publish(data, DatagramTopic, destinations(peerID), false)
}

// destinations is the address list one peer id makes. LiveKit reads an empty
// list as the whole room.
func destinations(peerID string) []string {
	if peerID == "" {
		return nil
	}
	return []string{peerID}
}

// publish writes one data packet to the publisher channel of a lane.
//
// A closed session is over and says so; a plane that is gone, or has not
// negotiated this lane, is a lane that is not there right now, which a
// reconnect may still bring back. Either way nothing is written to a plane
// that has ended. The window between that check and the write closes itself:
// the engine closes the peer connections, and pion then refuses the write
// with an error of its own.
//
// A payload to the room from a client goes to the server the client
// confirmed, while that server is still in the room (roomDest).
//
// A lane over its high-water mark is where the two lanes part: the byte
// stream waits for room (awaitSendWindow), because a frame it drops is a
// frame the peer waits for forever, and the datagram lane drops. A datagram
// is dropped as well once its destination's relay window is on and more than
// a window and DatagramSlack are in flight to it, or a reliable send to it
// has been held for a probe interval.
//
// The byte stream then waits for its destination's relay window, which the
// lane's mark cannot see: the SFU takes everything at once and queues it
// toward a slow receiver without a limit. What went out is counted against
// the window afterwards, and a mark follows it when one is due (window.go).
// A send that was held while its destination's session ended is refused with
// Config.ErrEnded, and its frame never reaches the wire. A destination the
// room has reported gone has no window at all (windowKey).
func (l *Lanes) publish(payload []byte, topic string, dest []string, reliable bool) error {
	if l.closed() {
		return l.cfg.ErrClosed
	}
	p := l.current()
	if p == nil || p.Done() {
		return l.cfg.ErrNoChannel
	}
	dc := p.Publisher(reliable)
	if !laneOpen(dc) {
		return l.cfg.ErrNoChannel
	}
	keys, err := l.keys(p, dest)
	if err != nil {
		return err
	}
	keys = p.roomDest(keys)
	to, ok := p.addresses(keys)
	if !ok {
		return l.cfg.ErrEnded
	}
	key := p.windowKey(keys)
	if !reliable {
		if dc.BufferedAmount() > BufferHighWaterMark || (key != "" && p.win.Over(key, DatagramSlack, time.Now())) {
			p.dropLossy(l.cfg.Prefix)
			return nil
		}
	} else if held := l.awaitLane(p, dc, key); held != nil {
		return held
	}
	frame, err := proto.Marshal(DataPacket(payload, topic, to, reliable))
	if err != nil {
		return fmt.Errorf("%s marshal data packet: %w", l.cfg.Prefix, err)
	}
	if err := dc.Send(frame); err != nil {
		return fmt.Errorf("%s data channel send: %w", l.cfg.Prefix, err)
	}
	l.countRelayed(p, key, len(frame))
	return nil
}

// awaitLane holds a reliable send for the lane's mark and then for its
// destination's relay window.
func (l *Lanes) awaitLane(p *Plane, dc *webrtc.DataChannel, key string) error {
	epoch := p.relayEpoch(key)
	if err := l.awaitSendWindow(p, dc); err != nil {
		return err
	}
	return l.AwaitRelayWindow(p, key, epoch)
}

// keys maps the peer ids a payload is addressed to back to roster keys.
func (l *Lanes) keys(p *Plane, dest []string) ([]string, error) {
	if l.cfg.PeerName == nil || len(dest) == 0 {
		return dest, nil
	}
	key, ok := l.key(p, dest[0])
	if !ok {
		return nil, l.cfg.ErrEnded
	}
	return []string{key}, nil
}

// key is the roster key the peer id stands for.
func (l *Lanes) key(p *Plane, peerID string) (string, bool) {
	if l.cfg.PeerName == nil {
		return peerID, true
	}
	return p.keyOf(peerID, l.cfg.PeerName)
}

// name is the peer id the upper layer sees for key.
func (l *Lanes) name(p *Plane, key string) string {
	if l.cfg.PeerName == nil || key == "" {
		return key
	}
	return p.nameFor(key, l.cfg.PeerName)
}

// addresses is the identities the packet to keys goes to. Without bySID a key
// is one; with it, a key the roster does not hold has none.
func (p *Plane) addresses(keys []string) ([]string, bool) {
	if !p.bySID || len(keys) == 0 {
		return keys, true
	}
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		identity, ok := p.held(key)
		if !ok || identity == "" {
			return nil, false
		}
		out = append(out, identity)
	}
	return out, true
}

// awaitSendWindow holds the caller while the reliable lane is over its
// budget. pion's Send never blocks, so this is the only back-pressure the
// byte stream has: the caller waits here until the lane's low-water callback
// says the queue has drained back under the mark (Wire arms it).
//
// The waiter is taken before the gauge is read. A drain that lands between
// the two closes that very channel, so the wake it sends cannot be missed by
// a caller that was about to wait for it.
//
// A plane that ends while a caller is parked releases it with ErrClosed:
// pion runs the low-water callback only while the channel is open, so for a
// channel that is being closed the wake never comes.
func (l *Lanes) awaitSendWindow(p *Plane, dc *webrtc.DataChannel) error {
	for {
		window := p.sendWindow()
		if dc.BufferedAmount() <= BufferHighWaterMark {
			return nil
		}
		select {
		case <-window:
		case <-p.done:
			return l.cfg.ErrClosed
		case <-l.cfg.Closing:
			return l.cfg.ErrClosed
		}
	}
}

// HandlePacket routes one relayed packet by topic: a window frame is the
// relay window's and goes no further, the datagram topic feeds the lossy
// lane, everything else the byte stream. A packet that arrives on a plane
// that has ended belongs to a connection this session has already replaced,
// and is dropped.
func (l *Lanes) HandlePacket(p *Plane, frame []byte) {
	if l.closed() || p.Done() {
		return
	}
	var packet livekit.DataPacket
	if err := proto.Unmarshal(frame, &packet); err != nil {
		logger.Debugf("%s: data packet: %v", l.cfg.Prefix, err)
		return
	}
	user := packet.GetUser()
	if user == nil {
		// Speaker updates, transcriptions, chat and the rest of what the
		// room puts on these channels. None of it is ours.
		return
	}
	sender, byIdentity := l.sender(p, &packet)
	if sender == "" && p.bySID {
		// Nobody the roster can place.
		return
	}
	if sender != "" && sender == p.Local() {
		// Our own payload, relayed back to us. Nothing in the room should
		// send it, but a tunnel that reads its own bytes answers its own
		// handshake, so a packet stamped with this session's own key is
		// dropped wherever it came from.
		return
	}
	switch user.GetTopic() {
	case WindowTopic:
		l.handleWindowFrame(p, sender, byIdentity, user.GetPayload())
	case DatagramTopic:
		l.deliver(p, sender, user.GetPayload(), l.cfg.OnPeerDatagram, l.cfg.OnDatagram)
	default:
		l.deliver(p, sender, user.GetPayload(), l.cfg.OnPeerData, l.cfg.OnData)
	}
}

// sender is the key of a packet's sender, noted in the roster, and whether
// the key is one a window may be kept under.
func (l *Lanes) sender(p *Plane, packet *livekit.DataPacket) (string, bool) {
	if p.bySID {
		return p.senderSID(packet)
	}
	sender, byIdentity := SenderIdentity(packet)
	if byIdentity && sender != p.Local() {
		// Only an identity belongs in the roster. The sid fallback names the
		// same participant under an id no packet can be addressed to, and a
		// roster entry under it would hand WaitForPeer and every caller of
		// the peer list a participant they cannot reach.
		p.NotePeer(sender)
	}
	return sender, byIdentity
}

// senderSID is sender for a plane keyed by sid: the sid the packet is stamped
// with, else the one the roster holds for its identity, else none.
func (p *Plane) senderSID(packet *livekit.DataPacket) (string, bool) {
	user := packet.GetUser()
	identity := user.GetParticipantIdentity() //nolint:staticcheck // 1.5.3 wire
	if identity == "" {
		identity = packet.GetParticipantIdentity()
	}
	sid := user.GetParticipantSid() //nolint:staticcheck // 1.5.3 wire
	if sid == "" && identity != "" {
		sid = p.sidOf(identity)
	}
	if sid != "" && identity != "" {
		p.note(sid, identity)
	}
	return sid, sid != ""
}

// deliver hands one payload to the lane's callbacks: the per-peer one when
// the room named a sender and the upper layer routes by peer, the plain one
// otherwise. Payload bytes are never logged.
func (l *Lanes) deliver(p *Plane, sender string, payload []byte, toPeer func(string, []byte), plain func([]byte)) {
	switch {
	case toPeer != nil && sender != "":
		toPeer(l.name(p, sender), payload)
	case plain != nil:
		plain(payload)
	}
}

// CanSend reports whether the reliable lane is open and under its budget. A
// lane over the mark says no, because a Send issued there would park until it
// drains, and the layer above would rather hold its bytes than hand them to a
// queue that is not moving.
func (l *Lanes) CanSend() bool {
	return !l.closed() && laneReady(l.PublisherChannel(true))
}

// DatagramCanSend reports whether the lossy lane is open and under its
// budget. It negotiates alongside the reliable one and can lag it by a
// moment. Over the mark it says no, and the datagram writer above polls it:
// this is what stops the packet before the lane has to drop it.
func (l *Lanes) DatagramCanSend() bool {
	return !l.closed() && laneReady(l.PublisherChannel(false))
}

// SubscriberCanSend reports whether the subscriber PC is connected. Unlike
// CanSend it does not wait for the publisher PC, which negotiates second.
func (l *Lanes) SubscriberCanSend() bool {
	return !l.closed() && l.cfg.SubscriberConnected != nil && l.cfg.SubscriberConnected()
}

// GetBufferedAmount is what both publisher channels still hold.
func (l *Lanes) GetBufferedAmount() uint64 {
	var buffered uint64
	for _, dc := range []*webrtc.DataChannel{l.PublisherChannel(true), l.PublisherChannel(false)} {
		if dc != nil {
			buffered += dc.BufferedAmount()
		}
	}
	return buffered
}

// PublisherChannel returns the live publisher channel of one lane. A plane
// that is gone has no lane, whatever state its channels are still in: the
// engine ends the plane before pion closes them, and in that window publish
// already refuses. Everything that reports on a lane reads it through here,
// so the predicates and the write agree.
func (l *Lanes) PublisherChannel(reliable bool) *webrtc.DataChannel {
	p := l.current()
	if p == nil || p.Done() {
		return nil
	}
	return p.Publisher(reliable)
}

func laneOpen(dc *webrtc.DataChannel) bool {
	return dc != nil && dc.ReadyState() == webrtc.DataChannelStateOpen
}

// laneReady is what a lane has to be for the layer above to write on it: open,
// and holding less than one high-water mark of data it has not managed to
// send.
func laneReady(dc *webrtc.DataChannel) bool {
	return laneOpen(dc) && dc.BufferedAmount() <= BufferHighWaterMark
}

// LocalPeerID is the peer id this session is addressed by, empty until the
// engine has set the plane's own key. The SFU issues a fresh one per
// connection, so it changes under a rejoin.
func (l *Lanes) LocalPeerID() string {
	p := l.current()
	if p == nil {
		return ""
	}
	return l.name(p, p.Local())
}

// ConfirmPeer binds this session to the one remote peer the tunnel handshake
// authenticated.
//
// The binding belongs to the connection attempt that is live when it is
// made, and a rejoin does not carry it over: the SFU hands every connection
// fresh participant ids, so an identity confirmed under the previous attempt
// names nobody under the next one. The upper layer runs its handshake again
// after a reconnect and confirms again. What PeerSeen asks about is kept
// apart from the binding and outlives it: the server the last handshake
// confirmed.
//
// The confirmed server is also where this client's payloads to the room go
// while it is in the room, and what its relay window is kept toward; the
// server's window toward this client has to be on before the server's first
// reply byte. So the binding puts a mark of count 0 on the wire here, ahead
// of any data: the server arms its window on it, and a server of a build
// before the window drops it as a frame it cannot decrypt.
// A binding that moves to another peer ends the window toward the old one,
// and a send held on it with it.
func (l *Lanes) ConfirmPeer(peerID string) error {
	if peerID == "" {
		return fmt.Errorf("%w: empty identity", engine.ErrInvalidPeerID)
	}
	p := l.current()
	if p == nil || p.Done() {
		return l.cfg.ErrClosed
	}
	key, ok := l.key(p, peerID)
	if !ok {
		return l.cfg.ErrEnded
	}
	if old := p.confirmed.Swap(&key); old != nil && *old != key {
		p.forgetRelayPeer(*old)
	}
	l.server.Store(&key)
	l.sendWindowFrame(p, key, WindowMark, 0)
	return nil
}

// ResetPeer drops the confirmed binding, after an upper-layer handshake
// failure. The room roster is left alone: who is in the room is the room's
// statement, not this session's. The relay window toward the server that was
// bound goes with the binding, and a send held on it is refused: the session
// it belonged to is over.
func (l *Lanes) ResetPeer() {
	p := l.current()
	if p == nil {
		return
	}
	if old := p.confirmed.Swap(nil); old != nil {
		p.forgetRelayPeer(*old)
	}
}

// WaitForPeer blocks until someone else is in the room: the roster has named
// a participant, a data packet has arrived from one, or the handshake has
// confirmed one.
func (l *Lanes) WaitForPeer(ctx context.Context) error {
	ticker := time.NewTicker(peerPollInterval)
	defer ticker.Stop()
	for {
		if l.HasPeer() {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s wait for peer: %w", l.cfg.Prefix, ctx.Err())
		case <-l.cfg.Closing:
			return l.cfg.ErrClosed
		case <-ticker.C:
		}
	}
}

// HasPeer reports whether the live connection attempt knows of anyone else.
func (l *Lanes) HasPeer() bool {
	p := l.current()
	if p == nil {
		return false
	}
	return p.Confirmed() != "" || p.hasRemote()
}

// PeerSeen implements transport.PeerObserver: the server the last handshake
// this session completed confirmed is in the room, by the roster of the
// attempt that is live now. The client asks when a handshake has gone
// unanswered, to tell a server that is there and silent - its hello queued at
// the SFU behind a dead session's backlog - from an empty room.
//
// Nobody else counts. A room whose server has been retired can still hold a
// client of another device, and taking that for a peer had a client retry a
// dead room instead of failing over to the next. The binding cannot answer
// either: the client drops it before every handshake it retries, and a rejoin
// starts without one. The key can, across both: the SFU hands out a new one
// only to a connection that joins again, so a server that stayed is in the
// rejoined attempt's roster under the name it was confirmed by.
func (l *Lanes) PeerSeen() bool {
	server := loadString(&l.server)
	p := l.current()
	if server == "" || p == nil || p.Done() {
		return false
	}
	return p.InRoom(server)
}
