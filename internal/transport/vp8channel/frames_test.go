package vp8channel

// ai-generated: the whole file (issue #12: a data lane on a path that loses
// a few percent of its RTP packets).

import (
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// rtpPayload is about what one RTP packet of a VP8 frame carries.
const rtpPayload = 1200

// lossyRelay is one direction of a path that loses each RTP packet with
// probability loss, the way two of the public JVBs lost about one in
// twenty-five of the big ones. A frame reaches the receiver only when every
// packet of it does, so a frame of fifty packets is lost seven times in
// eight.
type lossyRelay struct {
	loss  float64
	delay time.Duration
	// rate is what a line at its end carries, bytes a second, with a queue for
	// whatever it is given; zero is no such line. free is when it has sent all
	// it holds.
	rate float64
	free time.Time
	// tap, when set before the relay is written to, is shown every frame.
	tap    func(frame []byte)
	mu     sync.Mutex
	rng    *rand.Rand
	frames chan relayedFrame
}

type relayedFrame struct {
	due  time.Time
	data []byte
}

func newLossyRelay(loss float64, delay time.Duration, seed uint64) *lossyRelay {
	return &lossyRelay{
		loss: loss, delay: delay, frames: make(chan relayedFrame, 4096),
		rng: rand.New(rand.NewPCG(seed, seed)), //nolint:gosec // a reproducible loss pattern, not a secret
	}
}

func (r *lossyRelay) write(frame []byte) bool {
	if r.tap != nil {
		r.tap(frame)
	}
	r.mu.Lock()
	lost := false
	for range (len(frame) + rtpPayload - 1) / rtpPayload {
		lost = lost || r.rng.Float64() < r.loss
	}
	sent := time.Now()
	if r.rate > 0 {
		sent = sent.Add(max(r.free.Sub(sent), 0) + time.Duration(float64(len(frame))/r.rate*float64(time.Second)))
		r.free = sent
	}
	r.mu.Unlock()
	if !lost {
		select {
		case r.frames <- relayedFrame{due: sent.Add(r.delay), data: append([]byte(nil), frame...)}:
		default:
		}
	}
	return true
}

// standing is how long the line at the end takes for what it holds.
func (r *lossyRelay) standing() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return max(time.Until(r.free), 0)
}

func (r *lossyRelay) run(ctx context.Context, to func([]byte)) {
	for {
		select {
		case <-ctx.Done():
			return
		case frame := <-r.frames:
			time.Sleep(time.Until(frame.due))
			to(frame.data)
		}
	}
}

// TestDataLaneKeepsMovingOnAPathThatLosesPackets pulls through a path that
// loses one RTP packet in sixteen, 25 ms each way. With frames of fifty
// packets almost every frame is lost, and so is every KCP segment in it:
// KCP resends the same segments in the same full frames, backs their
// timeouts off each time they are lost again, and the transfer crawls while
// the small control frames still get through. Live, S0 ran into its five
// minutes that way on two of the public JVBs, which lost about one packet
// in twenty-five. A lane that shrinks its frames until most of them get
// through keeps the transfer moving.
func TestDataLaneKeepsMovingOnAPathThatLosesPackets(t *testing.T) {
	const (
		loss     = 0.06
		delay    = 25 * time.Millisecond
		pull     = 1 << 20
		deadline = 30 * time.Second
	)
	toClient, toServer := newLossyRelay(loss, delay, 1), newLossyRelay(loss, delay, 2)
	var pulled atomic.Int64
	client := newLossyTestTransport(t, transport.Config{
		OnData: func(b []byte) { pulled.Add(int64(len(b))) },
	}, toServer)
	server := newLossyTestTransport(t, transport.Config{OnPeerData: func(string, []byte) {}}, toClient)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go toClient.run(ctx, client.handleIncomingFrame)
	go toServer.run(ctx, server.handleIncomingFrame)
	if err := client.ConfirmPeer(server.LocalPeerID()); err != nil {
		t.Fatalf("ConfirmPeer: %v", err)
	}
	waitFor(t, 5*time.Second, "the server to see the client", func() bool {
		return server.peers.get(client.localEpochValue()) != nil
	})
	peer := client.LocalPeerID()
	start := time.Now()
	go sendChunks(ctx, pull, func(b []byte) error { return server.SendTo(peer, b) })
	for pulled.Load() < pull {
		if time.Since(start) > deadline {
			t.Fatalf("pulled %d of %d in %s", pulled.Load(), pull, deadline)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("pulled %d KiB in %s", pull>>10, time.Since(start).Round(time.Millisecond))
}

// newLossyTestTransport is a transport with the app's vp8channel numbers
// that writes its samples to relay.
func newLossyTestTransport(t *testing.T, cfg transport.Config, relay *lossyRelay) *streamTransport {
	t.Helper()
	return newRelayTestTransport(t, cfg, relay, Options{FPS: 60, BatchSize: 64})
}

// newRelayTestTransport is a transport with the given vp8channel numbers that
// writes its samples to relay.
func newRelayTestTransport(t *testing.T, cfg transport.Config, relay *lossyRelay, opts Options) *streamTransport {
	t.Helper()
	cfg.ChannelID = "lossy-test"
	tr := newStreamTransport(&fakeVideoStream{canSend: true}, nil, cfg, opts)
	tr.sampleWriter = relay.write
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// TestDeliveryTrackJudgesABucketOnceOneAfterTheNextIsAnswered: a frame that
// waits for the repair of a packet is answered after the ones that passed it,
// so an answer for the next bucket does not close this one.
func TestDeliveryTrackJudgesABucketOnceOneAfterTheNextIsAnswered(t *testing.T) {
	var track deliveryTrack
	const at = 10_000 // ms, bucket 41
	bucket := int64(at/deliveryBucketMs + 1)
	push, ack := delivery{pushes: 1}, delivery{acks: 1}
	for i := range uint32(8) {
		track.count(at+i, push)
	}
	track.count(at+1, ack)
	track.count(at+deliveryBucketMs, push)
	track.count(at+deliveryBucketMs, ack)
	if d := track.take(0); d != (delivery{}) {
		t.Fatalf("take = %+v with only the next bucket answered, want none judged", d)
	}
	track.count(at+7, ack)                   // the repaired frame's
	track.count(at-20*deliveryBucketMs, ack) // an answer to a push no longer counted
	track.count(at+2*deliveryBucketMs, push)
	track.count(at+2*deliveryBucketMs, ack)
	if d := track.take(0); d != (delivery{pushes: 8, acks: 2}) {
		t.Fatalf("take = %+v, want the first bucket's 8 pushes and 2 acks", d)
	}
	track.count(at+2, ack) // late, for a bucket already judged
	track.count(at+3*deliveryBucketMs, push)
	track.count(at+3*deliveryBucketMs, ack)
	if d := track.take(0); d != (delivery{pushes: 1, acks: 1}) {
		t.Fatalf("take = %+v, want the next bucket's 1 and 1 and no late answer", d)
	}
	track.count(at+4*deliveryBucketMs, delivery{pushes: 5, acks: 5})
	track.count(at+6*deliveryBucketMs, push)
	track.count(at+6*deliveryBucketMs, ack)
	if d := track.take(bucket + 5); d != (delivery{}) {
		t.Fatalf("take = %+v from before from, want them cleared, not counted", d)
	}
}

// TestDeliveryTrackTakesOnlyTheStampsOfItsPushes: what stands in an
// acknowledgement is its sender's to say, and anyone in the room can send one.
// A stamp from before the first push had the buckets indexed by less than zero.
func TestDeliveryTrackTakesOnlyTheStampsOfItsPushes(t *testing.T) {
	for _, c := range []struct {
		name   string
		pushed []uint32
		acked  []uint32
	}{
		{"nothing went out yet", nil, []uint32{0, 0x80000001, 5000}},
		{"older than the session", []uint32{1_000_000}, []uint32{0xFFFF0000, 0x80000001 + 1_000_000}},
		{"not sent yet", []uint32{1_000_000}, []uint32{1_000_000 + deliveryBucketMs, 1_000_000 + math.MaxInt32}},
	} {
		var track deliveryTrack
		for _, ts := range c.pushed {
			track.count(ts, delivery{pushes: 1})
		}
		was := track.clock
		for _, ts := range c.acked {
			track.count(ts, delivery{acks: 1})
		}
		if track.newestAck != 0 || track.clock != was {
			t.Errorf("%s: the count went by the stamps %x: newest answered %d, clock %+v", c.name, c.acked, track.newestAck, track.clock)
		}
	}
}

// TestFrameCapGoesOnAfterAStampFromTheFuture: once one had moved the clock,
// every bucket was judged before its answers were in and no cap was ever put on
// again.
func TestFrameCapGoesOnAfterAStampFromTheFuture(t *testing.T) {
	var d capDrive
	d.over(4, flatPath(1))
	d.track.count(d.ts+3_600_000, delivery{acks: 1})
	sizes := d.over(40, edgePath(16))
	if d.cap.limit == 0 || meanSize(sizes[20:]) > 24 {
		t.Fatalf("no cap on a path that keeps up with 16 packets a frame: %v", sizes)
	}
}

// fullFrame is a full frame in the tests of the cap, in KCP packets.
const fullFrame = 53

// capDrive writes frames under a cap to a path, as a lane with more to send
// than the cap lets out.
type capDrive struct {
	cap   frameCap
	track deliveryTrack
	ts    uint32
}

// over writes fifteen frames a bucket, sixty a second, for so many buckets.
// path is the share it answers of frames of a size. It returns the size of
// every bucket's frames.
func (d *capDrive) over(buckets int, path func(size int) float64) []int {
	sizes := make([]int, 0, buckets)
	for range buckets {
		d.ts += deliveryBucketMs
		size := cmp.Or(d.cap.limit, fullFrame)
		sizes = append(sizes, size)
		for range 15 {
			for range size {
				d.cap.pushed(&d.track, d.ts)
			}
			d.cap.wrote(&d.track, d.ts, size)
		}
		d.cap.held = d.cap.limit > 0
		d.track.count(d.ts, delivery{acks: int(path(size)*float64(15*size) + 0.5)})
		d.cap.judge(&d.track, fullFrame)
	}
	return sizes
}

// flatPath answers the same share whatever the size of the frames.
func flatPath(share float64) func(int) float64 {
	return func(int) float64 { return share }
}

// edgePath answers up to edge packets a frame and nothing of what is over it:
// a policer, or a peer that keeps up with so many.
func edgePath(edge int) func(int) float64 {
	return func(size int) float64 { return min(float64(edge)/float64(size), 1) }
}

func meanSize(sizes []int) float64 {
	sum := 0
	for _, size := range sizes {
		sum += size
	}
	return float64(sum) / float64(len(sizes))
}

// TestFrameCapFollowsWhatThePathKeepsUpWith: over the edge what comes back of
// a frame stays the same, so that is where the cap goes, and it stays about
// there, however far under a full frame it is.
func TestFrameCapFollowsWhatThePathKeepsUpWith(t *testing.T) {
	for _, edge := range []int{36, 26, 16, 8} {
		var d capDrive
		d.over(40, edgePath(edge))
		sizes := d.over(240, edgePath(edge))
		if got := meanSize(sizes); got < 0.8*float64(edge) || got > 1.15*float64(edge) {
			t.Errorf("edge %d: frames of %.1f packets on average over a minute, want about the edge: %v", edge, got, sizes)
		}
		over := 0
		for _, size := range sizes {
			if float64(size) > 1.15*float64(edge)+1 {
				over++
			}
		}
		if over > len(sizes)/10 {
			t.Errorf("edge %d: over it for %d buckets of %d, want a raise that hurts taken back at once and tried seldom: %v",
				edge, over, len(sizes), sizes)
		}
	}
}

// wholePath answers a frame if each of its packets arrives, and what came of
// it if the answer does: a peer that reads whole frames only, on a relay that
// repairs nothing.
func wholePath(arrives float64) func(int) float64 {
	return func(size int) float64 { return math.Pow(arrives, float64(size)+1) }
}

// TestFrameCapComesOffTheSmallestFrames: what comes back of full frames there
// says one packet a frame or two, and one is answered no better than
// cappedShare, so frames that small were never raised again. The cut stops at
// minFramePackets, and what the path answers of those is no reason to stay.
func TestFrameCapComesOffTheSmallestFrames(t *testing.T) {
	for _, arrives := range []float64{0.96, 0.95, 0.94} {
		for _, clean := range []int{0, 20} { // buckets before the losses came
			var d capDrive
			d.over(clean, flatPath(1))
			sizes := d.over(280, wholePath(arrives))
			low := slices.Index(sizes, minFramePackets)
			if low < 0 || slices.Min(sizes) < minFramePackets {
				t.Errorf("%.2f arrives: frames down to %d packets, want %d: %v", arrives, slices.Min(sizes), minFramePackets, sizes)
				continue
			}
			after := sizes[low:]
			if got := meanSize(after); got < 1.25*minFramePackets || slices.Max(after) > 24 {
				t.Errorf("%.2f arrives: frames of %.1f packets on average, want them raised with care: %v", arrives, got, after)
			}
		}
	}
}

// TestFrameCapLetsGoOnceThePathIsClean: the cap goes up a quarter at a time
// and then lifts.
func TestFrameCapLetsGoOnceThePathIsClean(t *testing.T) {
	var d capDrive
	d.over(40, edgePath(16))
	if d.cap.limit == 0 {
		t.Fatal("no cap on a path that keeps up with 16 packets a frame")
	}
	sizes := d.over(100, flatPath(1))
	if d.cap.limit != 0 {
		t.Fatalf("still at most %d packets a frame after 25 s of a clean path: %v", d.cap.limit, sizes)
	}
	for i := 1; i < len(sizes); i++ {
		if was, is := sizes[i-1], sizes[i]; is < was || is > was+max(was/4, 1) && is != fullFrame {
			t.Fatalf("the cap went from %d to %d, want a quarter up at a time", was, is)
		}
	}
}

// TestFrameCapGoesBackOnceABurstIsOver: frames that came back whole until a
// burst of losses do so after it, and the lane is not left to raise them a
// quarter at a time.
func TestFrameCapGoesBackOnceABurstIsOver(t *testing.T) {
	var d capDrive
	d.over(20, flatPath(1))
	d.over(6, edgePath(16))
	if d.cap.limit == 0 {
		t.Fatal("no cap a second and a half into the losses")
	}
	if sizes := d.over(20, flatPath(1)); slices.Index(sizes, fullFrame) > 10 || slices.Index(sizes, fullFrame) < 0 {
		t.Fatalf("full frames came back late after a burst of losses: %v", sizes)
	}
}

// TestFrameCapGoesBackOnlyOnce: where the losses have come to stay the size
// that read clean before them is tried once.
func TestFrameCapGoesBackOnlyOnce(t *testing.T) {
	var d capDrive
	d.over(20, flatPath(1))
	d.over(40, edgePath(16))
	sizes := d.over(240, edgePath(16))
	if high := slices.Max(sizes); high > 24 {
		t.Fatalf("frames of %d packets a minute after the path took to keeping up with 16: %v", high, sizes)
	}
}

// TestFrameCapTakesBackACutThatDoesNotHelp: a path that loses the same share
// of small frames as of big ones gets its big ones back, and is asked again
// half a minute later, not sooner.
func TestFrameCapTakesBackACutThatDoesNotHelp(t *testing.T) {
	for _, share := range []float64{0.7, 0.5, 0.2} {
		var d capDrive
		d.over(16, flatPath(share)) // the cut and its trial
		sizes := d.over(flatBuckets-20, flatPath(share))
		if slices.Min(sizes) != fullFrame {
			t.Errorf("share %.1f: a cut that helped nothing within half a minute of the last: %v", share, sizes)
		}
		if sizes := d.over(40, flatPath(share)); slices.Min(sizes) == fullFrame {
			t.Errorf("share %.1f: the path was not asked again after half a minute", share)
		}
	}
}

// TestFrameCapHoldsOnAPathThatCarriesNextToNothing: a line of half a megabit
// answers one packet in a hundred of full frames, thirty times what it carries.
// That is still an answer, and frames of which it answers ten times the share
// stay, though four fifths of those are lost as well.
func TestFrameCapHoldsOnAPathThatCarriesNextToNothing(t *testing.T) {
	for _, carried := range []float64{0.3, 0.6, 1.1} { // packets a frame
		var d capDrive
		path := func(size int) float64 { return carried / float64(size) }
		d.over(24, path)
		if sizes := d.over(240, path); meanSize(sizes) > 1.5*minFramePackets || slices.Max(sizes) > 2*minFramePackets {
			t.Errorf("%.1f packets of a frame get through: frames of %.1f packets on average, want about %d: %v",
				carried, meanSize(sizes), minFramePackets, sizes)
		}
	}
}

// TestFrameCapStaysOffAPathThatLosesALittle: a peer that reads every packet by
// itself answers 0.83 of what goes out at five packets lost in a hundred with
// nothing repaired, and there is nothing for smaller frames to help.
func TestFrameCapStaysOffAPathThatLosesALittle(t *testing.T) {
	for _, share := range []float64{1, 0.96, 0.89, 0.83, 0.77} {
		var d capDrive
		if sizes := d.over(240, flatPath(share)); slices.Min(sizes) != fullFrame {
			t.Errorf("share %.2f: the frames were cut to %d packets", share, slices.Min(sizes))
		}
	}
}

// TestFrameCapComesBackFromADarkSpellOnALossyPath: a dark spell halves the
// frames, and a path that never answers more than it does now still gets its
// full ones back.
func TestFrameCapComesBackFromADarkSpellOnALossyPath(t *testing.T) {
	for _, share := range []float64{1, 0.9, 0.8, 0.6} {
		var d capDrive
		d.over(4, flatPath(share))
		if !d.cap.halve(fullFrame) || d.cap.limit != fullFrame/2 {
			t.Fatalf("limit = %d after a dark spell, want half of full", d.cap.limit)
		}
		if sizes := d.over(200, flatPath(share)); sizes[len(sizes)-1] != fullFrame {
			t.Errorf("share %.1f: frames of %d packets 50 s after a dark spell, want full ones: %v",
				share, sizes[len(sizes)-1], sizes)
		}
	}
}

// TestFrameCapWaitsForASecondLossyReading: one bad reading is bad luck.
func TestFrameCapWaitsForASecondLossyReading(t *testing.T) {
	var d capDrive
	for range 20 {
		d.over(2, flatPath(0.3)) // one judgement's worth
		if sizes := d.over(8, flatPath(1)); slices.Min(sizes) != fullFrame {
			t.Fatalf("the frames were cut to %d packets after one lossy reading", slices.Min(sizes))
		}
	}
}

// TestFrameCapDecidesByMoreThanOneRun: a peer that reads whole frames only
// answers 0.3 of one run of full frames and 0.7 of the next. The cut goes by
// both, and one bad run after it does not say that smaller frames are no help.
func TestFrameCapDecidesByMoreThanOneRun(t *testing.T) {
	var d capDrive
	d.over(2, flatPath(0.3))
	d.over(4, flatPath(0.7))
	if d.cap.limit != 21 { // half of a full frame came back, and firstCut of that
		t.Fatalf("the first cut went to %d packets a frame, want 21", d.cap.limit)
	}
	d.over(4, flatPath(0.5))
	if sizes := d.over(10, flatPath(0.95)); slices.Max(sizes) == fullFrame {
		t.Fatalf("the cut was taken back after one bad run: %v", sizes)
	}
}

// TestFrameCapStaysWhileItHoldsNothingBack: a lane that has gone quiet writes
// a packet now and then and gets all of them back, which says nothing of how
// a full frame would fare.
func TestFrameCapStaysWhileItHoldsNothingBack(t *testing.T) {
	var d capDrive
	d.over(40, edgePath(16))
	limit := d.cap.limit
	if limit == 0 {
		t.Fatal("no cap on a path that keeps up with 16 packets a frame")
	}
	d.cap.held = false
	for range 400 {
		d.ts += deliveryBucketMs
		for range 5 {
			d.cap.pushed(&d.track, d.ts)
			d.cap.wrote(&d.track, d.ts, 1)
		}
		d.track.count(d.ts, delivery{acks: 5})
		d.cap.judge(&d.track, fullFrame)
	}
	if d.cap.limit != limit {
		t.Fatalf("at most %d packets a frame after a quiet spell, want still %d", d.cap.limit, limit)
	}
}

// TestFrameCapIsForTheBigFrames: the pages of a browser are a few full frames
// among many small ones that come back whole, and the cap goes by the full
// ones; a lane that writes nothing but small frames has nothing to cut.
func TestFrameCapIsForTheBigFrames(t *testing.T) {
	drive := func(big int) *frameCap {
		var (
			f     frameCap
			track deliveryTrack
			ts    uint32
		)
		for range 12 {
			ts += deliveryBucketMs
			for _, size := range []int{big, 1, 1, 1, 1, 1, 1, big, 1, 1, 1, 1, 1} {
				for range size {
					f.pushed(&track, ts)
				}
				f.wrote(&track, ts, size)
			}
			track.count(ts, delivery{acks: 11 + 2*min(big, big/4+4)})
			f.judge(&track, fullFrame)
			if f.limit > 0 {
				break
			}
		}
		return &f
	}
	if f := drive(48); f.limit < 8 || f.limit > 16 {
		t.Errorf("at most %d packets a frame where 16 came back of 48, want about that", f.limit)
	}
	if f := drive(10); f.limit != 0 {
		t.Errorf("at most %d packets a frame for a lane whose frames hold 10 and lose a third", f.limit)
	}
}

func TestFrameCapHalvesAsTheLaneGoesDarkAndForgets(t *testing.T) {
	var (
		f     frameCap
		track deliveryTrack
	)
	f.pushed(&track, 10_000)
	newest := f.newest
	f.pushed(&track, 9_000) // a probe goes out with the stamp it was held back with
	if f.newest != newest {
		t.Fatalf("a push stamped a second ago took the newest bucket from %d to %d", newest, f.newest)
	}
	f.seen, f.lossy = delivery{pushes: 50, acks: 1}, delivery{pushes: 64}
	f.home, f.wait = 48, maxRaiseBuckets
	if !f.halve(64) || f.limit != 32 || f.seen != (delivery{}) || f.lossy != (delivery{}) || f.since != f.newest+1 {
		t.Fatalf("after going dark: %+v, want half of full and the evidence dropped", f)
	}
	if f.home != 0 || f.wait != 0 {
		t.Fatalf("after going dark the frames go back to %d at once, or wait %d buckets for a raise; want neither", f.home, f.wait)
	}
	for f.limit > minFramePackets {
		f.halve(64)
	}
	if f.halve(64) || f.limit != minFramePackets {
		t.Fatalf("limit = %d, want it to stop at %d", f.limit, minFramePackets)
	}
	single := frameCap{}
	if single.halve(1) || single.limit != 0 {
		t.Fatalf("limit = %d for a lane that writes one packet a frame, want none", single.limit)
	}
}

// kcpSegmentAt is one KCP segment of a command, a timestamp and a body.
func kcpSegmentAt(cmd byte, ts uint32, body string) []byte {
	seg := make([]byte, kcp.IKCP_OVERHEAD+len(body))
	binary.LittleEndian.PutUint32(seg, kcpConvID)
	seg[kcpCmdOff] = cmd
	binary.LittleEndian.PutUint32(seg[kcpTSOff:], ts)
	binary.LittleEndian.PutUint32(seg[kcpLenOff:], uint32(len(body))) //nolint:gosec // test body
	copy(seg[kcp.IKCP_OVERHEAD:], body)
	return seg
}

func TestStampsOfReadsTheLastPushAndAck(t *testing.T) {
	segment := func(cmd uint8, ts uint32, data string) []byte { // number ts + 100
		seg := kcpSegmentAt(cmd, ts, data)
		binary.LittleEndian.PutUint32(seg[kcpSNOff:], ts+100)
		return seg
	}
	packet := append(append(append(segment(kcp.IKCP_CMD_ACK, 5, ""), segment(kcp.IKCP_CMD_ACK, 6, "")...),
		segment(kcp.IKCP_CMD_PUSH, 7, "ab")...), segment(kcp.IKCP_CMD_PUSH, 8, "c")...)
	want := packetStamp{push: 8, pushSN: 108, ack: 6, pushed: true, acked: true}
	if st := stampsOf(packet); st != want {
		t.Fatalf("stampsOf = %+v, want %+v", st, want)
	}
	hostile := segment(kcp.IKCP_CMD_ACK, 9, "")
	binary.LittleEndian.PutUint32(hostile[kcpLenOff:], 0xffffffff)
	hostile = append(hostile, segment(kcp.IKCP_CMD_PUSH, 10, "")...)
	if st := stampsOf(hostile); st.pushed || !st.acked || st.ack != 9 {
		t.Fatalf("stampsOf read past a length longer than the packet: %+v", st)
	}
}

// judgeCleanPath drives a frame cap over a lossless path in steps of 50 ms: each
// step pushes 20 packets stamped now, and every packet pushed a round trip
// ago comes back acknowledged. It returns the lowest share judged and the cap
// at the end.
func judgeCleanPath(start uint32, steps int) (float64, int) {
	const (
		stepMs = 50
		rttMs  = 150
		n      = 20
	)
	var (
		f     frameCap
		track deliveryTrack
	)
	low, sent, ts := 1.0, map[uint32]int{}, start
	for range steps {
		for range n {
			f.pushed(&track, ts)
		}
		f.wrote(&track, ts, n)
		sent[ts] = n
		track.count(ts-rttMs, delivery{acks: sent[ts-rttMs]})
		delete(sent, ts-rttMs)
		if share, _ := f.judge(&track, 64); share != 0 {
			low = min(low, share)
		}
		ts += stepMs
	}
	return low, f.limit
}

// TestFrameCapKeepsFullFramesAcrossTheKCPClockWrap runs a lossless path over
// the instant kcp-go's millisecond clock wraps, 49.7 days into a process.
// Read as 32-bit numbers the timestamps after it fall behind the newest one
// acknowledged before it, every bucket is judged before its acknowledgements
// arrive, and the lane ends up capped at its smallest frame for the rest of
// the session.
func TestFrameCapKeepsFullFramesAcrossTheKCPClockWrap(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start uint32
	}{
		{"away from the wrap", 1_000_000},
		{"across the wrap", math.MaxUint32 - 5000},
	} {
		if low, limit := judgeCleanPath(tc.start, 600); limit != 0 {
			t.Errorf("%s: a lossless path ends capped at %d packets a frame (lowest share judged %.2f)",
				tc.name, limit, low)
		}
	}
}

// TestDeliveryTrackJudgesTheWrappedBucketsInOrder is the tracker side of the
// same wrap: read as 32-bit numbers, the buckets after it fall behind the
// newest one answered before it, so the newest answered pins there and every
// bucket after the wrap is judged the moment it is counted, before its
// answers are back.
func TestDeliveryTrackJudgesTheWrappedBucketsInOrder(t *testing.T) {
	var track deliveryTrack
	before := uint32(math.MaxUint32 - 100)
	push, ack := delivery{pushes: 1, frames: 1, sizes: 1}, delivery{acks: 1}
	track.count(before, push) // answered, just before the wrap
	track.count(before, ack)
	track.count(50, push)  // after it, its answer still on its way
	track.count(300, push) // and one that is answered already
	track.count(300, ack)
	if d := track.take(0); d.pushes != 1 || d.acks != 1 {
		t.Fatalf("take = %+v across the wrap, want the one bucket answered before it: "+
			"a bucket after the wrap must wait for a later answer like any other", d)
	}
}

func TestStampClockUnwrapsAcrossTheWrap(t *testing.T) {
	var c stampClock
	c.pushed(math.MaxUint32 - 100)
	if c.newest != math.MaxUint32-100 {
		t.Fatalf("first stamp = %d, want it as it came", c.newest)
	}
	c.pushed(50)
	if c.newest != math.MaxUint32+51 {
		t.Fatalf("a stamp past the wrap = %d, want %d", c.newest, int64(math.MaxUint32)+51)
	}
	c.pushed(math.MaxUint32 - 40)
	if c.newest != math.MaxUint32+51 {
		t.Fatalf("newest = %d after an older stamp, want the newest one", c.newest)
	}
	if got, want := c.at(math.MaxUint32-40), int64(math.MaxUint32)-40; got != want {
		t.Fatalf("an older stamp = %d, want %d", got, want)
	}
}
