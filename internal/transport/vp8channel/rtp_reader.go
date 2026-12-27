package vp8channel

import (
	"slices"
	"strings"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
	"github.com/openlibrecommunity/olcrtc/internal/transport/common"
)

// reorderWindow bounds how many out-of-order RTP packets the reorder buffer
// holds while waiting for a gap to fill. Real SFUs reorder within a handful of
// packets; once this many newer packets pile up behind a hole, the missing
// sequence is treated as genuinely lost and we advance, so a truly dropped
// packet cannot stall delivery indefinitely. A run of packets that were handed
// on already counts as one (heldPacket).
const reorderWindow = 256

// reorderHold bounds how long a gap is kept open for the packet that is
// missing from it. The count bound alone is reached in a fraction of a second
// at full rate, but a stream down to keepalives and probes - an idle peer, or
// one whose lane is waiting out a dark path - brings a dozen packets a second,
// and one lost packet held control and data behind it for twenty seconds, long
// enough for the sender to count the path dark (issue #12).
//
// It has to outlast a repair, not just reordering: where an engine asks the
// relay for what is missing it asks every nackInterval (package engine), so a
// repaired packet lands that and a round trip late. A gap given up sooner
// throws the repair away and loses the frame anyway. Three hundred covers a
// round trip of 200 ms, and still ends the twenty-second holds it was added
// for. What can be read without the missing packet does not wait for it
// (passOn).
//
// ai-generated: the time bound.
const reorderHold = 300 * time.Millisecond

// Reordered RTP packets normally carry an MTU-sized payload. Larger buffers
// are not retained after delivery so one malformed packet cannot pin a large
// allocation in the reorder buffer's local free list.
const maxRetainedRTPPayloadCap = 2 * 1024

// maxAssembledFrameSize bounds one reassembled VP8 frame. The buffer only
// resets on a start-of-partition bit, a sequence gap or a marker bit, so a
// contiguous run of packets that never sets the marker grows it without limit
// - roughly 1.2 KB per packet, for as long as the peer keeps sending. The cap
// sits well above defaultMaxPayloadSize plus the batching overhead, so no
// legitimate frame reaches it.
const maxAssembledFrameSize = 4 * defaultMaxPayloadSize

// maxPassedOnFrame is the longest frame handed on behind a gap: the
// transport's own with all that is around it. A longer one is another
// publisher's video, which nothing here waits for.
const maxPassedOnFrame = defaultMaxPayloadSize + 4*1024

const (
	// vp8FlagStart is S in a VP8 payload descriptor's first byte (RFC 7741):
	// the start of a partition, which is where a frame of ours starts.
	vp8FlagStart = 0x10
	// vp8DescriptorMax is the longest descriptor vp8Payloader writes: the
	// flags and a picture id of 15 bits.
	vp8DescriptorMax = 4
)

// seqLess reports whether RTP sequence a precedes b using wrap-around aware
// comparison (RFC 1982 serial arithmetic on uint16).
func seqLess(a, b uint16) bool {
	// bit15 of the wrap-around difference is the serial sign bit: set means a
	// precedes b. Avoids a signed conversion gosec flags as overflow.
	return (a-b)&0x8000 != 0
}

// reorderBuffer restores RTP sequence order before frame assembly. The SFU may
// deliver packets out of order or drop them; feeding that stream straight into
// the strict contiguity check in processRTPPacket made every reorder look like
// loss and discarded whole frames (issue #95: ~80-90% of VP8 frames dropped on
// a live SFU). Buffering by sequence number and draining in order means only
// genuine loss produces a gap.
//
// Order is owed to the packets of one frame and not to the frames: what they
// carry are whole KCP packets, and KCP puts them in order itself. So a frame
// that is whole behind a gap is handed on at once, while the gap stays open
// for what is missing from it. A packet that is read alone (alone.go) needs no
// others, but its frame was sent in one go, and one missing in front of it may
// only have been overtaken: it waits until the next frame begins. KCP takes a
// packet for lost once later ones are answered before it.
//
// ai-generated: held as a list, and what is handed on behind a gap. With
// everything waiting for the lost packet's repair, whatever was in flight came
// a repair late: more than KCP waits for an answer, so it sent the whole
// flight again. With one packet in a hundred lost on each side of a
// laboratory room of 100 ms, 60% of a full lane was sent twice, and it
// carried 2 Mbit/s of its 28. With nothing waiting, a way that shuffles each
// frame within a millisecond had a fifth of it sent twice, and it carried 15.
type reorderBuffer struct {
	// held is what waits behind a gap, in sequence order.
	held    []heldPacket
	free    []*rtp.Packet
	nextSeq uint16
	started bool
	// edges says what a packet is to its frame; nil where nothing is handed on
	// behind a gap.
	edges func(*rtp.Packet) frameEdges
}

// heldPacket is a packet behind a gap or, with no pkt, the place of a run of
// them that was handed on: what comes for it again is dropped, and the
// position steps over it once it gets there. Of the edges a run keeps whether
// a frame opens in it.
type heldPacket struct {
	pkt *rtp.Packet
	frameEdges
	// seq is the first number it stands for and count how many: one for a
	// packet.
	seq, count uint16
	// since is when the gap in front of it was noticed.
	since time.Time
}

func newReorderBuffer() *reorderBuffer {
	return &reorderBuffer{}
}

// push adds pkt and synchronously delivers packets now available in strict
// sequence order. The caller reuses its read buffer, so buffered payloads are
// copied into reorder-owned storage and recycled immediately after deliver
// returns. deliver must not retain the packet. What pkt lets through behind a
// gap goes to ahead, which is not deliver: the frame with the gap may be half
// built there.
func (b *reorderBuffer) push(pkt *rtp.Packet, deliver, ahead func(*rtp.Packet)) {
	if !b.started {
		b.started = true
		b.nextSeq = pkt.SequenceNumber
	}
	// Drop packets older than our current position: already delivered, or
	// skipped past as lost.
	if seqLess(pkt.SequenceNumber, b.nextSeq) {
		return
	}
	now := time.Now()
	at, ok := b.hold(pkt, now)
	if !ok {
		return
	}
	if b.edges != nil && pkt.SequenceNumber != b.nextSeq {
		b.passOn(at, ahead)
	}
	b.drain(deliver)
	// Holding a full window behind a hole, or a hole open for longer than
	// reorderHold, means its packets are genuinely lost: go on from the
	// oldest one held.
	for len(b.held) > 0 && (len(b.held) > reorderWindow || now.Sub(b.held[0].since) > reorderHold) {
		b.nextSeq = b.held[0].seq
		b.drain(deliver)
	}
}

// hold puts a copy of pkt in its place and says where that is; false for a
// packet that was handed on already. A packet held under the same number
// gives way to the new one.
func (b *reorderBuffer) hold(pkt *rtp.Packet, now time.Time) (int, bool) {
	seq := pkt.SequenceNumber
	var edges frameEdges
	if b.edges != nil && seq != b.nextSeq {
		edges = b.edges(pkt)
	}
	at := len(b.held)
	for at > 0 && seqLess(seq, b.held[at-1].seq) {
		at--
	}
	if at > 0 && seq-b.held[at-1].seq < b.held[at-1].count {
		same := &b.held[at-1]
		if same.pkt == nil {
			return 0, false
		}
		b.recycle(same.pkt)
		same.pkt, same.frameEdges = b.clone(pkt), edges
		return at - 1, true
	}
	h := heldPacket{pkt: b.clone(pkt), frameEdges: edges, seq: seq, count: 1, since: now}
	if at < len(b.held) {
		h.since = b.held[at].since // a repair: the gap is as old as it was
	}
	b.held = slices.Insert(b.held, at, h)
	return at, true
}

// passOn hands on what the packet at `at` lets through, whatever is missing in
// front of it: the frame that is whole with it, or the packet itself if it is
// read alone, and with it those that waited for it.
func (b *reorderBuffer) passOn(at int, ahead func(*rtp.Packet)) {
	if b.held[at].opens {
		at = b.release(at, ahead)
	}
	if first, last, ok := b.wholeFrame(at); ok {
		b.handOn(first, last, ahead)
		return
	}
	if b.held[at].opens && !b.held[at].alone {
		at++ // it stays, and is what the next one may have waited for
	}
	for at < len(b.held) && b.held[at].alone && !b.waits(at) {
		at = b.handOn(at, at, ahead) + 1
	}
}

// release hands on the packets in front of `at` that waited for others of
// their frames: a later frame has begun, so what is still missing from theirs
// is lost. It returns where the one at `at` is then.
func (b *reorderBuffer) release(at int, ahead func(*rtp.Packet)) int {
	for i := 0; i < at; i++ {
		if b.held[i].alone {
			behind := len(b.held) - at
			i = b.handOn(i, i, ahead)
			at = len(b.held) - behind
		}
	}
	return at
}

// waits reports whether the packet at `at` may only have overtaken others of
// its frame: no later frame has begun, and something is missing between it and
// the frame's start, or that says the frame has to be put together.
func (b *reorderBuffer) waits(at int) bool {
	for _, later := range b.held[at+1:] {
		if later.opens {
			return false
		}
	}
	for ; !b.held[at].opens; at-- {
		if at == 0 || !b.adjoins(at) {
			return true
		}
	}
	return b.held[at].owed
}

// handOn hands on the packets held from first to last and returns where the
// run is that stands for them.
func (b *reorderBuffer) handOn(first, last int, ahead func(*rtp.Packet)) int {
	run := heldPacket{seq: b.held[first].seq, since: b.held[first].since}
	add := func(h heldPacket) {
		run.count += h.count
		run.opens = run.opens || h.opens
	}
	for _, h := range b.held[first : last+1] {
		ahead(h.pkt)
		b.recycle(h.pkt)
		add(h)
	}
	// Runs side by side are one.
	if first > 0 && b.held[first-1].pkt == nil && b.adjoins(first) {
		first--
		run.seq, run.since = b.held[first].seq, b.held[first].since
		add(b.held[first])
	}
	if last+1 < len(b.held) && b.held[last+1].pkt == nil && b.adjoins(last+1) {
		last++
		add(b.held[last])
	}
	b.held = slices.Replace(b.held, first, last+1, run)
	return first
}

// wholeFrame says from where to where the frame is held that the packet at
// `at` is of; false while a part of it is missing.
func (b *reorderBuffer) wholeFrame(at int) (int, int, bool) {
	first, last := at, at
	size := len(b.held[at].pkt.Payload)
	for !b.held[last].ends {
		last++
		if last == len(b.held) || !b.follows(last) {
			return 0, 0, false
		}
		size += len(b.held[last].pkt.Payload)
	}
	for !b.held[first].opens {
		if first == 0 || !b.follows(first) {
			return 0, 0, false
		}
		first--
		size += len(b.held[first].pkt.Payload)
	}
	return first, last, size <= maxPassedOnFrame
}

// adjoins reports whether nothing is missing between the one held at i and
// the one before it.
func (b *reorderBuffer) adjoins(i int) bool {
	return b.held[i-1].seq+b.held[i-1].count == b.held[i].seq
}

// follows reports whether both are packets, one after the other.
func (b *reorderBuffer) follows(i int) bool {
	return b.held[i].pkt != nil && b.held[i-1].pkt != nil && b.adjoins(i)
}

// drain pops what is contiguous from nextSeq on.
func (b *reorderBuffer) drain(deliver func(*rtp.Packet)) {
	n := 0
	for n < len(b.held) && b.held[n].seq == b.nextSeq {
		h := b.held[n]
		n++
		b.nextSeq += h.count
		if h.pkt != nil {
			deliver(h.pkt)
			b.recycle(h.pkt)
		}
	}
	b.held = slices.Delete(b.held, 0, n)
}

func (b *reorderBuffer) clone(pkt *rtp.Packet) *rtp.Packet {
	var clone *rtp.Packet
	if last := len(b.free) - 1; last >= 0 {
		clone = b.free[last]
		b.free = b.free[:last]
	} else {
		clone = &rtp.Packet{}
	}
	clone.Header = pkt.Header
	if cap(clone.Payload) < len(pkt.Payload) {
		clone.Payload = make([]byte, len(pkt.Payload))
	} else {
		clone.Payload = clone.Payload[:len(pkt.Payload)]
	}
	copy(clone.Payload, pkt.Payload)
	return clone
}

func (b *reorderBuffer) recycle(pkt *rtp.Packet) {
	pkt.Header = rtp.Header{}
	if cap(pkt.Payload) > maxRetainedRTPPayloadCap {
		pkt.Payload = nil
	} else {
		pkt.Payload = pkt.Payload[:0]
	}
	b.free = append(b.free, pkt)
}

// vp8Payloader packetizes a sample as pion's does with picture ids on: none
// for the first sample, one byte below 128 and two from there. It cuts a batch
// between its entries, which pion's cannot.
//
// ai-generated: the whole type.
type vp8Payloader struct {
	pictureID uint16
}

// descriptor is the payload descriptor of the next sample's packets, but for
// the S of the first.
func (p *vp8Payloader) descriptor() []byte {
	id := p.pictureID
	p.pictureID = (id + 1) & 0x7fff
	switch {
	case id == 0:
		return []byte{0}
	case id < 0x80:
		return []byte{0x80, 0x80, byte(id)}
	default:
		return []byte{0x80, 0x80, 0x80 | byte(id>>8), byte(id)} //nolint:gosec // the id's two halves
	}
}

// Payload implements rtp.Payloader. The sample is copied, never kept.
func (p *vp8Payloader) Payload(mtu uint16, sample []byte) [][]byte {
	if len(sample) == 0 || int(mtu) <= vp8DescriptorMax {
		return nil
	}
	descriptor := p.descriptor()
	room := int(mtu) - len(descriptor)
	ends, alone := shares(sample, min(epochHdrLen, len(sample)), len(sample), room, room)
	packets := make([][]byte, 0, len(ends))
	start := 0
	for i, end := range ends {
		packet := append(make([]byte, 0, len(descriptor)+addressEntryLen+end-start), descriptor...)
		switch {
		case i == 0:
			packet[0] |= vp8FlagStart
		case alone:
			packet = appendAddressEntry(packet, sample[tokenOff:epochHdrLen])
		}
		packets = append(packets, append(packet, sample[start:end]...))
		start = end
	}
	return packets
}

type vp8FrameState struct {
	vp8Pkt codecs.VP8Packet
	frameShares
}

// frameShares puts the shares of one frame together, in the order of their
// packets.
//
// ai-generated: the type, out of what the two codecs' assemblers had each.
type frameShares struct {
	frameBuf []byte
	// alone is the last share that was read alone, as a frame of its own.
	alone       []byte
	lastSeq     uint16
	haveLastSeq bool
	// frameValid is set while frameBuf holds the frame from its first share on.
	frameValid bool
	// owed is set once a share of the frame was not read alone: what was in it
	// comes with the whole frame.
	owed bool
}

func (s *frameShares) drop() {
	s.frameValid = false
	s.frameBuf = s.frameBuf[:0]
}

// follow drops what there is of a frame when a packet is missing in front of
// seq.
func (s *frameShares) follow(seq uint16) {
	if s.haveLastSeq && seq != s.lastSeq+1 {
		s.drop()
	}
	s.lastSeq, s.haveLastSeq = seq, true
}

// add takes a packet's share and returns what can be read with it: the share
// as a frame of its own, or the whole frame, which it says, or nil. batch is
// the share without what is behind the frame's batch, and first the
// transport's view of a frame's first share.
//
// A share that was read alone is kept for its frame all the same. A relay that
// cuts frames anew can have cut out one such share, and the rest of the frame
// has to be put together.
func (s *frameShares) add(share, batch []byte, opens, ends bool, first func([]byte) []byte) ([]byte, bool) {
	own := readAlone(s.alone, batch)
	if own != nil {
		s.alone = own
	}
	if opens {
		s.frameBuf = s.frameBuf[:0]
		s.frameValid, s.owed = true, false
	}
	if len(s.frameBuf)+len(share) > maxAssembledFrameSize {
		// A frame this large is not something the writer can produce, so the
		// marker bit is never coming. Drop what we have and wait for the next
		// start-of-partition rather than growing forever.
		s.drop()
	}
	if !s.frameValid {
		return own, false
	}
	s.frameBuf = append(s.frameBuf, share...)
	owed := own == nil
	if opens && !ends {
		own, owed = readFirst(first(s.frameBuf))
	}
	s.owed = s.owed || owed
	if !ends {
		return own, false
	}
	s.frameValid = false
	if !s.owed {
		return own, false
	}
	return s.frameBuf, true
}

// edges reads what processRTPPacket goes by: S opens a frame, the marker ends
// it.
func (*vp8FrameState) edges(pkt *rtp.Packet) frameEdges {
	var read codecs.VP8Packet
	share, err := read.Unmarshal(pkt.Payload)
	if err != nil {
		return frameEdges{ends: pkt.Marker}
	}
	edges := frameEdges{ends: pkt.Marker, alone: readsAlone(share)}
	if read.S == 1 {
		edges.open(share)
	}
	return edges
}

// processRTPPacket returns a VP8 frame's payload when it is whole or pkt can
// be read alone, nil otherwise. The result remains valid until the next call.
// Detects packet loss/reordering to avoid silently corrupting fragmented VP8
// frames.
func (s *vp8FrameState) processRTPPacket(pkt *rtp.Packet) []byte {
	s.follow(pkt.SequenceNumber)
	share, err := s.vp8Pkt.Unmarshal(pkt.Payload)
	if err != nil {
		s.drop()
		return nil
	}
	frame, whole := s.add(share, share, s.vp8Pkt.S == 1, pkt.Marker, func(first []byte) []byte { return first })
	if whole && len(frame) < epochHdrLen {
		return nil
	}
	return frame
}

func (p *streamTransport) handleRemoteTrack(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
	// The carrier's own codec is read. On VP8 that includes RED: a VK Calls
	// SFU forwards camera video wrapped in RFC 2198 RED even when the
	// publisher sent no redundancy, and the primary block is the VP8 packet
	// this transport assembles.
	if !p.carrier.accepts(track.Codec().MimeType) {
		go p.drainTrack(track)
		return
	}

	// We don't reset KCP here. Peer restarts are detected by the epoch
	// header on incoming frames, which works even when the SFU keeps
	// forwarding the same track across our restarts.
	go p.readVP8Track(track)
}

func (p *streamTransport) drainTrack(track *webrtc.TrackRemote) {
	buf := make([]byte, rtpBufSize)
	for {
		if _, _, err := track.Read(buf); err != nil {
			return
		}
	}
}

// mimeTypeRED is the RFC 2198 wrapper a track can arrive in; see
// common.REDPrimary.
const mimeTypeRED = "video/red"

func (p *streamTransport) readVP8Track(track *webrtc.TrackRemote) {
	red := strings.EqualFold(track.Codec().MimeType, mimeTypeRED)
	reader := newTrackReader(p.carrier)
	buf := make([]byte, rtpBufSize)
	var rtpCount, frameCount int
	onFrame := func(frame []byte) {
		frameCount++
		p.handleIncomingFrame(frame)
	}

	for {
		n, _, err := track.Read(buf)
		if err != nil {
			logger.Infof("vp8channel: readVP8Track closed track=%s rtp=%d frames=%d err=%v",
				track.ID(), rtpCount, frameCount, err)
			return
		}
		rtpCount++

		pkt := &rtp.Packet{}
		if pkt.Unmarshal(buf[:n]) != nil {
			continue
		}
		if red {
			payloadType, data, unwrapErr := common.REDPrimary(pkt.Payload)
			if unwrapErr != nil {
				continue
			}
			pkt.PayloadType = payloadType
			pkt.Payload = data
		}
		reader.push(pkt, onFrame)
	}
}

// trackReader turns the RTP packets of one track into frames: sequence order
// restored first, so that SFU reordering is not mistaken for loss.
//
// ai-generated: the type, out of readVP8Track.
type trackReader struct {
	reorder *reorderBuffer
	// inOrder builds the frame at the position, ahead the ones that are whole
	// behind a gap in it.
	inOrder, ahead frameAssembler
}

func newTrackReader(c *carrier) *trackReader {
	r := &trackReader{reorder: newReorderBuffer(), inOrder: c.assembler(), ahead: c.assembler()}
	r.reorder.edges = r.inOrder.edges
	return r
}

// push adds a packet of the track and hands on the frames it completes, each
// valid until onFrame returns.
func (r *trackReader) push(pkt *rtp.Packet, onFrame func([]byte)) {
	build := func(state frameAssembler) func(*rtp.Packet) {
		return func(ordered *rtp.Packet) {
			if frame := state.processRTPPacket(ordered); frame != nil {
				onFrame(frame)
			}
		}
	}
	r.reorder.push(pkt, build(r.inOrder), build(r.ahead))
}
