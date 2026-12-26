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
// packet cannot stall delivery indefinitely. A run of packets whose frames
// were handed on already counts as one (heldPacket).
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
// for. On a full lane that loses packets the places run out first: every
// packet of a broken frame takes one, so the 256 last some 210 ms at one lost
// packet in a hundred and 110 ms at three. What is whole behind the gap does
// not wait for it (passOn).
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

// vp8FlagStart is S in a VP8 payload descriptor's first byte (RFC 7741): the
// start of a partition, which is where a frame of ours starts.
const vp8FlagStart = 0x10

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
// Order is owed to the packets of one frame and not to the frames: each one
// carries whole KCP packets, and KCP puts them in order itself. So a frame
// that is whole behind a gap is handed on at once, and the gap stays open for
// the packet it is missing.
//
// ai-generated: held as a list, and what is handed on behind a gap. With
// every frame waiting for the lost one's repair, whatever was in flight came
// a repair late: more than KCP waits for an answer, so it sent the whole
// flight again. With one packet in a hundred lost on each side of a
// laboratory room of 100 ms, 60% of a full lane was sent twice, and it
// carried 2 Mbit/s of its 28.
type reorderBuffer struct {
	// held is what waits behind a gap, in sequence order.
	held    []heldPacket
	free    []*rtp.Packet
	nextSeq uint16
	started bool
	// edges says whether a packet opens a frame and whether it ends one; nil
	// where nothing is handed on behind a gap.
	edges func(*rtp.Packet) (first, last bool)
}

// heldPacket is a packet behind a gap or, with no pkt, the place of a run of
// them that was handed on: what comes for it again is dropped, and the
// position steps over it once it gets there.
type heldPacket struct {
	pkt *rtp.Packet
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
// returns. deliver must not retain the packet. The packets of a frame that
// pkt made whole behind a gap go to ahead, which is not deliver: the frame
// with the gap may be half built there.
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
	if b.edges != nil && at >= 0 && pkt.SequenceNumber != b.nextSeq {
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
		same.pkt = b.clone(pkt)
		return at - 1, true
	}
	h := heldPacket{pkt: b.clone(pkt), seq: seq, count: 1, since: now}
	if at < len(b.held) {
		h.since = b.held[at].since // a repair: the gap is as old as it was
	}
	b.held = slices.Insert(b.held, at, h)
	return at, true
}

// passOn hands on the frame that the packet at `at` made whole, whatever is
// missing in front of it.
func (b *reorderBuffer) passOn(at int, ahead func(*rtp.Packet)) {
	first, last, ok := b.wholeFrame(at)
	if !ok {
		return
	}
	run := heldPacket{seq: b.held[first].seq, since: b.held[first].since}
	for _, h := range b.held[first : last+1] {
		ahead(h.pkt)
		b.recycle(h.pkt)
		run.count++
	}
	// Runs side by side are one.
	if first > 0 && b.held[first-1].pkt == nil && b.adjoins(first) {
		first--
		run.seq, run.since = b.held[first].seq, b.held[first].since
		run.count += b.held[first].count
	}
	if last+1 < len(b.held) && b.held[last+1].pkt == nil && b.adjoins(last+1) {
		last++
		run.count += b.held[last].count
	}
	b.held = slices.Replace(b.held, first, last+1, run)
}

// wholeFrame says from where to where the frame is held that the packet at
// `at` is of; false while a part of it is missing.
func (b *reorderBuffer) wholeFrame(at int) (int, int, bool) {
	first, last := at, at
	size := len(b.held[at].pkt.Payload)
	for {
		if _, ends := b.edges(b.held[last].pkt); ends {
			break
		}
		last++
		if last == len(b.held) || !b.follows(last) {
			return 0, 0, false
		}
		size += len(b.held[last].pkt.Payload)
	}
	for {
		if opens, _ := b.edges(b.held[first].pkt); opens {
			break
		}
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

type vp8FrameState struct {
	vp8Pkt      codecs.VP8Packet
	frameBuf    []byte
	lastSeq     uint16
	haveLastSeq bool
	frameValid  bool
}

// edges reads what processRTPPacket goes by: S opens a frame, the marker ends
// it.
func (*vp8FrameState) edges(pkt *rtp.Packet) (bool, bool) {
	return len(pkt.Payload) > 0 && pkt.Payload[0]&vp8FlagStart != 0, pkt.Marker
}

// processRTPPacket returns a complete VP8 frame payload when fully assembled,
// nil otherwise. The result remains valid until the next call. Detects packet
// loss/reordering to avoid silently corrupting fragmented VP8 frames.
func (s *vp8FrameState) processRTPPacket(pkt *rtp.Packet) []byte {
	if s.haveLastSeq && pkt.SequenceNumber != s.lastSeq+1 {
		s.frameValid = false
		s.frameBuf = s.frameBuf[:0]
	}
	s.lastSeq = pkt.SequenceNumber
	s.haveLastSeq = true

	vp8Payload, err := s.vp8Pkt.Unmarshal(pkt.Payload)
	if err != nil {
		s.frameValid = false
		s.frameBuf = s.frameBuf[:0]
		return nil
	}

	if s.vp8Pkt.S == 1 {
		s.frameBuf = s.frameBuf[:0]
		s.frameValid = true
	}

	if !s.frameValid {
		return nil
	}

	if len(s.frameBuf)+len(vp8Payload) > maxAssembledFrameSize {
		// A frame this large is not something the writer can produce, so the
		// marker bit is never coming. Drop what we have and wait for the next
		// start-of-partition rather than growing forever.
		s.frameValid = false
		s.frameBuf = s.frameBuf[:0]
		return nil
	}

	s.frameBuf = append(s.frameBuf, vp8Payload...)

	if !pkt.Marker {
		return nil
	}

	frame := s.frameBuf
	s.frameBuf = s.frameBuf[:0]
	s.frameValid = false
	if len(frame) >= epochHdrLen {
		return frame
	}
	return nil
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
