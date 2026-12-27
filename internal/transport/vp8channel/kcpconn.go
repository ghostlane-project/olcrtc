package vp8channel

import (
	"encoding/binary"
	"hash/crc32"
	"net"
	"sync"
	"sync/atomic"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// wireCRCLen is the size of the CRC32 trailer appended to every KCP packet
// on the wire. KCP is handed to kcp-go with block=nil (no FEC, no checksum),
// so the vp8channel provider - a video stream an SFU may transcode or reorder -
// has no integrity protection at all. A real UDP datagram carries a checksum
// and is dropped on mismatch; without an equivalent, a single flipped byte
// rides through KCP as valid in-order data and corrupts the encrypted muxconn
// stream above it, tripping "chacha20poly1305: message authentication failed"
// (issue #109). The CRC restores UDP-equivalent semantics: a corrupted packet
// is dropped so KCP retransmits it.
const wireCRCLen = 4

// warnInterval rate-limits the drop/truncation warnings.
const warnInterval = 5 * time.Second

// crcTable uses the Castagnoli polynomial for hardware-accelerated checksums
// (SSE4.2 on amd64) on this throughput hot path.
var crcTable = crc32.MakeTable(crc32.Castagnoli) //nolint:gochecknoglobals // shared read-only CRC table

func fakeUDPAddr() *net.UDPAddr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}

// kcpConn is a net.PacketConn implementation that bridges kcp-go on top of
// the vp8channel byte-message provider.
//
//	kcp.UDPSession  ──Write──▶  WriteTo  ──▶ outbound chan  ──▶ VP8 wire
//	kcp.UDPSession  ◀──Read──   ReadFrom  ◀── inbound (deliver) ◀── VP8 wire
//
// All packet boundaries are preserved by the underlying transport, which is
// exactly what KCP expects from a UDP-like conn.
type kcpConn struct {
	out chan<- *packetBuffer
	// acks, when set, takes the packets that only acknowledge the peer, so
	// the lane writes them ahead of its queued data: an acknowledgement
	// behind seconds of pushes tells the peer the path is dark.
	// ai-generated: issue #12.
	acks      chan<- *packetBuffer
	in        chan *packetBuffer
	inPools   [4]sync.Pool
	outPools  [4]sync.Pool
	addr      *net.UDPAddr
	closed    chan struct{}
	closeOnce sync.Once

	// epochHdr is prepended to every outgoing KCP packet so that the peer
	// can detect a session restart on our side (see transport.go for the
	// layout). The dst portion can be re-pointed via setHeader once the
	// remote peer's epoch is learned, so downlink/uplink can be addressed
	// to a specific participant instead of broadcast; a server's per-peer
	// session has its src re-pointed too when the server's epoch rotates
	// (readdressPeers). Guarded by hdrMu.
	hdrMu    sync.RWMutex
	epochHdr [epochHdrLen]byte

	// dropped counts packets discarded because the inbound queue was full,
	// corrupt counts packets rejected by the CRC check, and truncated counts
	// reads whose destination buffer was too small for the packet. All three
	// are otherwise-invisible failure modes, so they are reported through
	// warnRateLimitedf.
	dropped      atomic.Uint64
	corrupt      atomic.Uint64
	truncated    atomic.Uint64
	lastWarnNano atomic.Int64

	// lastAck is when the peer last answered a push or a window probe, on
	// monoNow's clock. The data lane reads it to tell a dark path from a
	// slow one. holdEvery is non-zero while the lane holds pushes back:
	// WriteTo then drops the pushes KCP resends but one per holdEvery, the
	// next due at probeAt, and lets through whatever answers the peer.
	// ai-generated: issue #12.
	lastAck   atomic.Int64
	holdEvery atomic.Int64
	probeAt   atomic.Int64
	// probeMu guards probeBuf, the newest push held back, which probe()
	// sends again when the next one is due. probeOut is probe()'s copy of
	// it, touched by the lane's writer alone.
	// ai-generated: issue #12.
	probeMu  sync.Mutex
	probeBuf []byte
	probeOut []byte

	// maxUnsent is how many packets may wait on out before a sender waits for
	// the writer; 0, as on the control plane, is no bound. The data lane sets
	// it (tookPackets) and wakes the sender through room (awaitWriter).
	// ai-generated: both fields.
	maxUnsent atomic.Int64
	room      chan struct{}

	// peerWindow is the widest receive window the peer has named, in segments,
	// zero until it has said anything (notePeer).
	// ai-generated: the field.
	peerWindow atomic.Int64

	// longest is the longest packet the peer has sent, in bytes, which says
	// whether it has these lanes (rcvWindow).
	// ai-generated: the field.
	longest atomic.Int64

	// sent is the number of the push KCP sends next, answered that of the
	// oldest one the peer still waits for (noteSent, notePeer, underway).
	// ai-generated: both fields.
	sent, answered atomic.Uint32

	// delivery counts the packets with a push the data lane writes and the
	// acknowledgements that come back for them, for the lane's frame cap.
	// ai-generated: issue #12.
	delivery deliveryTrack

	mu        sync.Mutex
	rDeadline time.Time
	wDeadline time.Time
}

type packetBuffer struct {
	data []byte
	pool *sync.Pool
	// queued is when WriteTo queued the packet, on monoNow's clock; zero on
	// the inbound side. ai-generated: issue #12, a capped lane drops pushes
	// that waited too long.
	queued int64
}

func packetBufferClass(size int) (int, int, bool) {
	switch {
	case size <= 256:
		return 0, 256, true
	case size <= 512:
		return 1, 512, true
	case size <= 1024:
		return 2, 1024, true
	case size <= 1536:
		return 3, 1536, true
	default:
		return 0, size, false
	}
}

func acquirePacketBuffer(pools *[4]sync.Pool, size int) *packetBuffer {
	class, capacity, pooled := packetBufferClass(size)
	if !pooled {
		return &packetBuffer{data: make([]byte, size)}
	}
	pool := &pools[class]
	if value := pool.Get(); value != nil {
		packet, ok := value.(*packetBuffer)
		if ok {
			packet.data = packet.data[:size]
			packet.pool = pool
			return packet
		}
	}
	return &packetBuffer{data: make([]byte, size, capacity), pool: pool}
}

func (p *packetBuffer) release() {
	if p == nil || p.pool == nil {
		return
	}
	pool := p.pool
	p.pool = nil
	p.data = p.data[:0]
	pool.Put(p)
}

// setHeader re-points the outgoing frame header (used to update the dst epoch
// after the peer is latched). Safe for concurrent use with WriteTo.
func (c *kcpConn) setHeader(hdr [epochHdrLen]byte) {
	c.hdrMu.Lock()
	c.epochHdr = hdr
	c.hdrMu.Unlock()
}

func newKCPConn(out chan<- *packetBuffer, inboundCap int, epochHdr [epochHdrLen]byte) *kcpConn {
	if inboundCap <= 0 {
		inboundCap = 1024
	}
	conn := &kcpConn{
		out:      out,
		in:       make(chan *packetBuffer, inboundCap),
		addr:     fakeUDPAddr(),
		closed:   make(chan struct{}),
		room:     make(chan struct{}, 1),
		epochHdr: epochHdr,
	}
	return conn
}

// awaitWriter blocks while the writer has maxUnsent packets or more to write.
//
// KCP's send window bounds what is unacknowledged, and it has to be wide
// enough for the longest path; whatever of it the path does not hold stands in
// out, in one line. A new stream's first bytes joined the end of that line:
// 1.5 MB in front of a writer of 2.4 MB/s, twice or three times over by the
// time a page had answered. What waits above KCP waits in smux instead, where
// the streams take turns.
//
// ai-generated: the whole method.
func (c *kcpConn) awaitWriter() error {
	for {
		limit := c.maxUnsent.Load()
		if limit <= 0 || int64(len(c.out)) < limit {
			return nil
		}
		select {
		case <-c.room:
		case <-c.closed:
			return net.ErrClosed
		}
	}
}

// tookPackets is the writer's side of awaitWriter, called every tick: from now
// on limit packets may wait, and a sender goes on if fewer do.
//
// ai-generated: the whole method.
func (c *kcpConn) tookPackets(limit int) {
	c.maxUnsent.Store(int64(limit))
	if len(c.out) >= limit {
		return
	}
	select {
	case c.room <- struct{}{}:
	default: // a wake is already waiting to be read
	}
}

// deliver hands an incoming wire payload to the KCP read loop. The trailing
// CRC32 is verified and stripped first: a mismatch means the provider corrupted
// the packet, so we drop it (KCP retransmits via SACK) instead of feeding
// garbage into KCP and, ultimately, the muxconn AEAD (issue #109). Drops on
// overflow are intentional - KCP will detect the loss via SACK and retransmit -
// but they are counted and reported, because a queue that keeps overflowing is
// the difference between "KCP recovered a packet" and "the reader cannot keep
// up and throughput is quietly capped".
func (c *kcpConn) deliver(payload []byte) {
	if len(payload) < wireCRCLen {
		c.corrupt.Add(1)
		return
	}
	body := payload[:len(payload)-wireCRCLen]
	want := binary.BigEndian.Uint32(payload[len(payload)-wireCRCLen:])
	if crc32.Checksum(body, crcTable) != want {
		c.corrupt.Add(1)
		return
	}
	c.notePeer(body) // ai-generated: issue #12
	packet := acquirePacketBuffer(&c.inPools, len(body))
	copy(packet.data, body)
	select {
	case c.in <- packet:
	case <-c.closed:
		packet.release()
	default:
		packet.release()
		c.warnRateLimitedf("inbound queue full, dropped %d packet(s) (corrupt=%d)",
			c.dropped.Add(1), c.corrupt.Load())
	}
}

// notePeer reads what a packet of the peer's says of the pushes: the last one
// it acknowledges and, in every segment, the one it still waits for. Beside that
// stands its receive window. The widest it has named is its size: a narrower one
// says how much of it is taken just then. And its length says which lanes the
// peer has, see rcvWindow.
//
// Anyone in the room can send one. A packet of another conversation goes no
// further than KCP and says nothing here either, and what the peer waits for is
// never past what went out.
//
// ai-generated: the whole method.
func (c *kcpConn) notePeer(body []byte) {
	if len(body) < kcp.IKCP_OVERHEAD || binary.LittleEndian.Uint32(body) != kcpConvID {
		return
	}
	if answers(body) {
		c.lastAck.Store(monoNow())
	}
	if st := stampsOf(body); st.acked {
		c.delivery.count(st.ack, delivery{acks: 1})
	}
	if una := binary.LittleEndian.Uint32(body[kcpUNAOff:]); ahead(una, c.sent.Load()) <= 0 {
		later(&c.answered, una)
	}
	most(&c.peerWindow, int64(binary.LittleEndian.Uint16(body[kcpWndOff:])))
	most(&c.longest, int64(len(body)))
}

// most raises v to n.
//
// ai-generated: the whole function.
func most(v *atomic.Int64, n int64) {
	for {
		was := v.Load()
		if n <= was || v.CompareAndSwap(was, n) {
			return
		}
	}
}

// rcvWindow is the receive window a constrained host names its peer for data,
// by the longest packet it has had from it (kcpOldPeerRcvWnd).
//
// ai-generated: the whole method.
func (c *kcpConn) rcvWindow() int {
	if c.longest.Load() == kcpMTU {
		return kcpConstrainedRcvWnd
	}
	return kcpOldPeerRcvWnd
}

// noteSent reads the number of the last push of a packet KCP sends.
//
// ai-generated: the whole method.
func (c *kcpConn) noteSent(packet []byte) {
	if st := stampsOf(packet); st.pushed {
		later(&c.sent, st.pushSN+1)
	}
}

// later raises a segment number to sn. The numbers wrap.
//
// ai-generated: the whole function.
func later(number *atomic.Uint32, sn uint32) {
	for {
		was := number.Load()
		if ahead(sn, was) <= 0 || number.CompareAndSwap(was, sn) {
			return
		}
	}
}

// ahead is how far a push is in front of another, less than zero behind it.
//
// ai-generated: the whole function.
func ahead(push, other uint32) int {
	return int(int32(push - other)) //nolint:gosec // the signed difference is the point
}

// underway is how many pushes are not answered yet, counted from the oldest.
//
// ai-generated: the whole method.
func (c *kcpConn) underway() int {
	return max(ahead(c.sent.Load(), c.answered.Load()), 0)
}

// warnRateLimitedf emits at most one warning per warnInterval so a sustained
// drop storm cannot itself become the problem.
func (c *kcpConn) warnRateLimitedf(format string, args ...any) {
	now := time.Now().UnixNano()
	last := c.lastWarnNano.Load()
	if now-last < int64(warnInterval) {
		return
	}
	if !c.lastWarnNano.CompareAndSwap(last, now) {
		return
	}

	logger.Warnf("vp8channel: "+format, args...)
}

func (c *kcpConn) ReadFrom(p []byte) (int, net.Addr, error) {
	c.mu.Lock()
	deadline := c.rDeadline
	c.mu.Unlock()

	var timerC <-chan time.Time
	if !deadline.IsZero() {
		d := time.Until(deadline)
		if d <= 0 {
			return 0, nil, TimeoutError{}
		}
		t := time.NewTimer(d)
		defer t.Stop()
		timerC = t.C
	}

	select {
	case packet := <-c.in:
		n := copy(p, packet.data)
		packetLen := len(packet.data)
		packet.release()
		if n < packetLen {
			// KCP always reads with a full-MTU buffer, so this means the
			// packet exceeded the MTU: the tail is lost and KCP will see a
			// malformed segment. Never silently.
			c.warnRateLimitedf("read buffer too small: %d of %d bytes, %d truncated read(s)",
				n, packetLen, c.truncated.Add(1))
		}
		return n, c.addr, nil
	case <-c.closed:
		return 0, nil, net.ErrClosed
	case <-timerC:
		return 0, nil, TimeoutError{}
	}
}

// hold has WriteTo drop pushes but one per every; zero lets them all through,
// and the push kept to probe with goes. Left for the next dark spell it went
// out with the stamp of this one, and KCP took all the time between the two for
// a round trip: its timer went to a minute, and one more loss left the lane
// silent for as long.
//
// ai-generated: issue #12.
func (c *kcpConn) hold(every time.Duration) {
	c.probeAt.Store(0)
	c.holdEvery.Store(int64(every))
	if every == 0 {
		c.probeMu.Lock()
		c.probeBuf = c.probeBuf[:0]
		c.probeMu.Unlock()
	}
}

// withheld reports whether WriteTo drops p: a push, while pushes are held
// back. What answers the peer always goes. The newest push held back is kept
// for probe() to send.
//
// ai-generated: issue #12.
func (c *kcpConn) withheld(p []byte) bool {
	if c.holdEvery.Load() == 0 || answers(p) || !pushes(p) {
		return false
	}
	c.keepProbe(p)
	return true
}

// keepProbe remembers a push that was dropped rather than sent, as the one
// probe() sends while the lane is dark.
//
// ai-generated: issue #12.
func (c *kcpConn) keepProbe(p []byte) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	if c.holdEvery.Load() != 0 { // the spell may have ended since p was held back
		c.probeBuf = append(c.probeBuf[:0], p...)
	}
}

// probe sends the newest push held back, once per hold interval, so the peer
// has something to answer while the lane is dark. Leaving that to whatever
// KCP happens to resend does not work: kcp-go backs each segment's timeout
// off every time it goes unanswered, so the next resend can be seconds away
// and the lane never learns the path is back.
//
// ai-generated: the whole function (issue #12).
func (c *kcpConn) probe() {
	every := c.holdEvery.Load()
	now, at := monoNow(), c.probeAt.Load()
	if every == 0 || now < at {
		return
	}
	c.probeMu.Lock()
	c.probeOut = append(c.probeOut[:0], c.probeBuf...)
	c.probeMu.Unlock()
	if len(c.probeOut) == 0 { // due still, for the next push held back
		return
	}
	if !c.probeAt.CompareAndSwap(at, now+every) {
		return
	}
	// The lane's own writer calls this, and it is what drains the queue, so
	// a probe waits for no room: with none there is plenty on its way out
	// already, and the next interval brings another probe.
	packet := c.wrap(c.probeOut)
	select {
	case c.out <- packet:
	default:
		packet.release()
	}
}

func (c *kcpConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	c.noteSent(p)
	if c.withheld(p) { // ai-generated: issue #12, as a full path would drop it
		return len(p), nil
	}
	return c.enqueue(p)
}

// wrap builds the wire packet for a KCP packet. Layout: [epoch header][KCP
// packet p][CRC32(p)]. The receiver strips the epoch header before
// deliver(), which then verifies and strips the CRC.
func (c *kcpConn) wrap(p []byte) *packetBuffer {
	packet := acquirePacketBuffer(&c.outPools, epochHdrLen+len(p)+wireCRCLen)
	packet.queued = monoNow()
	buf := packet.data
	c.hdrMu.RLock()
	copy(buf, c.epochHdr[:])
	c.hdrMu.RUnlock()
	copy(buf[epochHdrLen:], p)
	binary.BigEndian.PutUint32(buf[epochHdrLen+len(p):], crc32.Checksum(p, crcTable))
	return packet
}

// enqueue wraps a KCP packet for the wire and queues it for the lane.
func (c *kcpConn) enqueue(p []byte) (int, error) {
	packet := c.wrap(p)
	if c.acks != nil && answers(p) && !pushes(p) { // ai-generated: issue #12
		select {
		case c.acks <- packet:
			return len(p), nil
		default: // full: it waits with the data
		}
	}

	c.mu.Lock()
	deadline := c.wDeadline
	c.mu.Unlock()

	var timerC <-chan time.Time
	if !deadline.IsZero() {
		d := time.Until(deadline)
		if d <= 0 {
			return 0, TimeoutError{}
		}
		t := time.NewTimer(d)
		defer t.Stop()
		timerC = t.C
	}

	select {
	case c.out <- packet:
		return len(p), nil
	case <-c.closed:
		packet.release()
		return 0, net.ErrClosed
	case <-timerC:
		packet.release()
		return 0, TimeoutError{}
	}
}

func (c *kcpConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *kcpConn) LocalAddr() net.Addr { return c.addr }

func (c *kcpConn) SetDeadline(t time.Time) error {
	_ = c.SetReadDeadline(t)
	_ = c.SetWriteDeadline(t)
	return nil
}

func (c *kcpConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.rDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *kcpConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.wDeadline = t
	c.mu.Unlock()
	return nil
}

// TimeoutError is a net.Error indicating a deadline exceeded.
type TimeoutError struct{}

// kcp-go and everything else on this path classify read/write failures with
// errors.As(err, &net.Error). That interface still lists the deprecated
// Temporary method, so dropping it would silently stop TimeoutError being
// recognised as a timeout at all.
var _ net.Error = TimeoutError{}

func (TimeoutError) Error() string { return "i/o timeout" }

// Timeout reports that this error is a timeout.
func (TimeoutError) Timeout() bool { return true }

// Temporary reports that this error is temporary.
func (TimeoutError) Temporary() bool { return true }
