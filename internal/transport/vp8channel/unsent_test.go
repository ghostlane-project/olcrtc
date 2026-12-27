package vp8channel

import (
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// ai-generated: the whole file.

// agedPayload is one message of fullLane's sender: when it was sent, by
// monoNow, and padding.
const agedPayload = 16 << 10

// laneRounds is how many seconds in a row the tests below look at a full lane
// before they give up on a clean one. What they look for is the lane's doing in
// every second; a machine that stands still for a moment spoils one.
const laneRounds = 12

// fullLane is a client and a server over a path that loses nothing, and a
// sender on one side that always has more for the lane. path is the relay it
// writes to and arrived gets its messages. It returns the most a lane carries, a
// second after the sender began.
func fullLane(t *testing.T, opts Options, path *lossyRelay, down bool, arrived func([]byte)) float64 {
	t.Helper()
	toClient, toServer := path, newLossyRelay(0, path.delay, 2)
	if !down {
		toClient, toServer = toServer, toClient
	}
	client := newRelayTestTransport(t, transport.Config{OnData: arrived}, toServer, opts)
	server := newRelayTestTransport(t, transport.Config{
		OnPeerData: func(_ string, b []byte) { arrived(b) },
	}, toClient, opts)
	ctx := t.Context()
	go toClient.run(ctx, client.handleIncomingFrame)
	go toServer.run(ctx, server.handleIncomingFrame)
	if err := client.ConfirmPeer(server.LocalPeerID()); err != nil {
		t.Fatalf("ConfirmPeer: %v", err)
	}
	waitFor(t, 5*time.Second, "the server to see the client", func() bool {
		return server.peers.get(client.localEpochValue()) != nil
	})
	send := client.Send
	if down {
		peer := client.LocalPeerID()
		send = func(b []byte) error { return server.SendTo(peer, b) }
	}
	go func() {
		for ctx.Err() == nil {
			b := make([]byte, agedPayload)
			binary.BigEndian.PutUint64(b, uint64(monoNow())) //nolint:gosec // never negative
			if send(b) != nil {
				return
			}
		}
	}()
	time.Sleep(time.Second)
	return client.fullRate()
}

// TestAFullLaneKeepsLittleInFrontOfWhatIsSentNext fills a lane and measures
// how long a message takes from the call that sends it to the peer. Whatever
// the send window lets in stands in one line in front of it: with nothing but
// the window in the way that was the whole window, seconds of the lane's rate,
// and every new stream of the tunnel waited it out several times over before
// its first byte.
func TestAFullLaneKeepsLittleInFrontOfWhatIsSentNext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		down bool
	}{{"server to client", true}, {"client to server", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var (
				mu   sync.Mutex
				ages []time.Duration
			)
			path := newLossyRelay(0, 10*time.Millisecond, 1)
			full := fullLane(t, Options{FPS: 30, BatchSize: 16}, path, tc.down, func(b []byte) {
				if len(b) == agedPayload {
					mu.Lock()
					defer mu.Unlock()
					ages = append(ages, time.Duration(monoNow()-int64(binary.BigEndian.Uint64(b)))) //nolint:gosec // our own clock
				}
			})
			take := func() []time.Duration {
				mu.Lock()
				defer mu.Unlock()
				got := ages
				ages = nil
				return got
			}
			take()
			for range laneRounds {
				began := time.Now()
				time.Sleep(time.Second)
				got, took := take(), time.Since(began)
				if len(got) == 0 {
					continue
				}
				slices.Sort(got)
				rate, median := float64(len(got)*agedPayload)/took.Seconds(), got[len(got)/2]
				t.Logf("%.0f of %.0f KiB/s, a message takes %s, the slowest %s", rate/1024, full/1024,
					median.Round(time.Millisecond), got[len(got)-1].Round(time.Millisecond))
				if rate >= full/2 && median <= 400*time.Millisecond {
					return
				}
			}
			t.Error("in no second was a message a few frames' time on its way over a lane at half its rate or more")
		})
	}
}

// TestALaneKeepsLittleInTheQueueOfASlowLine: both kinds of lanes, a client's and
// the one a server has for each of its peers, ask their session for its round
// trip and keep no more under way than a line of 5 Mbit/s takes. By its peer's
// window alone a lane has four megabytes there, seven seconds of the line.
func TestALaneKeepsLittleInTheQueueOfASlowLine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		down bool
	}{{"server to client", true}, {"client to server", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := newLossyRelay(0, 25*time.Millisecond, 1)
			path.rate = 5e6 / 8
			var came atomic.Int64
			fullLane(t, Options{FPS: 60, BatchSize: 64}, path, tc.down, func(b []byte) { came.Add(int64(len(b))) })
			for range laneRounds {
				began, longest := time.Now(), time.Duration(0)
				came.Store(0)
				for time.Since(began) < time.Second {
					longest = max(longest, path.standing())
					time.Sleep(10 * time.Millisecond)
				}
				carried := float64(came.Load()) / time.Since(began).Seconds()
				t.Logf("%.0f of %.0f KiB/s with up to %s in the line's queue", carried/1024, path.rate/1024,
					longest.Round(time.Millisecond))
				if carried >= path.rate/2 && longest <= 300*time.Millisecond {
					return
				}
			}
			t.Error("in no second did the lane keep the line busy with a short queue in it")
		})
	}
}

// TestAPathThatLosesNothingCarriesNothingTwice fills a lane over a path that
// loses nothing and counts the segments that go out more than once. A lane
// writes and answers once a frame, so an acknowledgement is up to two frames
// later than the last one was; a resend timer closer to the round trip than
// that fires on segments that are on their way, and what it resends takes the
// lane's room from new data: more than a quarter of a full lane was repeats.
func TestAPathThatLosesNothingCarriesNothingTwice(t *testing.T) {
	var (
		mu            sync.Mutex
		seen          = make(map[uint32]struct{})
		pushed, again int
	)
	path := newLossyRelay(0, 25*time.Millisecond, 1)
	path.tap = func(frame []byte) {
		if _, src, _, ok := parseEpochHeader(frame); !ok || src&controlEpochFlag != 0 {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		splitKCPPayload(frame[epochHdrLen:], func(packet []byte) {
			if len(packet) < wireCRCLen {
				return
			}
			for _, sn := range pushSNs(packet[:len(packet)-wireCRCLen]) {
				if _, twice := seen[sn]; twice {
					again++
				}
				seen[sn] = struct{}{}
				pushed++
			}
		})
	}
	full := fullLane(t, Options{FPS: 60, BatchSize: 64}, path, true, func([]byte) {})
	take := func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		sent, twice := pushed, again
		pushed, again = 0, 0
		return sent, twice
	}
	take()
	for range laneRounds {
		time.Sleep(time.Second)
		sent, twice := take()
		t.Logf("%d segments a second of the %.0f the lane can write, %d%% of them again",
			sent, full/kcpMTU, 100*twice/max(sent, 1))
		if float64(sent) >= full/kcpMTU/4 && twice <= sent/10 {
			return
		}
	}
	t.Error("in every second segments went out again over a path that loses nothing")
}

// pushSNs is the sequence numbers of a KCP packet's pushes.
func pushSNs(segs []byte) []uint32 {
	var sns []uint32
	for len(segs) >= kcp.IKCP_OVERHEAD {
		if segs[kcpCmdOff] == kcp.IKCP_CMD_PUSH {
			sns = append(sns, binary.LittleEndian.Uint32(segs[kcpSNOff:]))
		}
		size := binary.LittleEndian.Uint32(segs[kcpLenOff:])
		rest := segs[kcp.IKCP_OVERHEAD:]
		if uint64(size) > uint64(len(rest)) {
			break
		}
		segs = rest[size:]
	}
	return sns
}

// TestASenderWaitingForTheWriterEndsWithTheConn closes the conn under a
// sender the lane has told to wait.
func TestASenderWaitingForTheWriterEndsWithTheConn(t *testing.T) {
	out := make(chan *packetBuffer, 8)
	conn := newKCPConn(out, 1, testEpochHdr(1))
	for range 2 {
		if _, err := conn.WriteTo(make([]byte, 100), nil); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
	}
	conn.tookPackets(2)
	done := make(chan error, 1)
	go func() { done <- conn.awaitWriter() }()
	select {
	case err := <-done:
		t.Fatalf("a sender went on with a full queue in front of it: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	_ = conn.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the conn closed and the sender heard nothing of it")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the conn closed and the sender still waits")
	}
}

// TestASenderGoesOnOnceTheWriterHasTakenEnough is the other way out of the
// wait, and the plane without a bound, which never waits.
func TestASenderGoesOnOnceTheWriterHasTakenEnough(t *testing.T) {
	out := make(chan *packetBuffer, 8)
	conn := newKCPConn(out, 1, testEpochHdr(1))
	for range 4 {
		if _, err := conn.WriteTo(make([]byte, 100), nil); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
	}
	if err := conn.awaitWriter(); err != nil {
		t.Fatalf("a conn nobody bounds made its sender wait: %v", err)
	}
	conn.tookPackets(2)
	done := make(chan error, 1)
	go func() { done <- conn.awaitWriter() }()
	for range 2 {
		(<-out).release()
		conn.tookPackets(2)
	}
	select {
	case err := <-done:
		t.Fatalf("a sender went on with two packets of two in the queue: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	(<-out).release()
	conn.tookPackets(2)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("awaitWriter: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the writer took what was queued and the sender still waits")
	}
}

// nameWindow delivers an acknowledgement of a peer with room for wnd segments.
func nameWindow(conn *kcpConn, wnd uint16) {
	ack := kcpSegmentAt(kcp.IKCP_CMD_ACK, 1, "")
	binary.LittleEndian.PutUint16(ack[kcpWndOff:], wnd)
	conn.deliver(binary.BigEndian.AppendUint32(ack, crc32.Checksum(ack, crcTable)))
}

// TestALaneTakesNoMoreThanThePeerHasRoomFor: what the peer's receive window
// does not let into the path stands inside KCP, so the lane's window follows
// the widest one the peer has named, and a moment's narrower one changes
// nothing.
func TestALaneTakesNoMoreThanThePeerHasRoomFor(t *testing.T) {
	tr := newStreamTransport(&fakeVideoStream{canSend: true}, nil,
		transport.Config{ChannelID: "peer-window"}, Options{FPS: 60, BatchSize: 64})
	out := make(chan *packetBuffer, 8)
	conn := newKCPConn(out, 8, testEpochHdr(1))
	var windows []int
	lane := &dataLane{
		out: out, conn: func() *kcpConn { return conn },
		window: func(segments int) { windows = append(windows, segments) }, name: "peer-window",
	}
	names := func(wnd uint16) {
		nameWindow(conn, wnd)
		lane.flush(tr, func([]byte) bool { return true })
	}
	lane.flush(tr, func([]byte) bool { return true })
	for _, wnd := range []uint16{500, 512, 40, 512} {
		names(wnd)
	}
	if want := []int{500, 512}; !slices.Equal(windows, want) {
		t.Fatalf("the lane asked KCP for windows of %v segments, want %v", windows, want)
	}
	// A peer with room for more than the transport keeps in flight changes
	// nothing either.
	names(kcpSndWnd + 1)
	if got := windows[len(windows)-1]; got != tr.sendWindow {
		t.Fatalf("the lane asked KCP for %d segments, want the transport's %d", got, tr.sendWindow)
	}
}

// TestALaneThatStartsOverTakesThePeersWindowAgain: a restarted plane is a new
// session with KCP's own window, whoever the peer is and however early it says
// that it has the room it had.
func TestALaneThatStartsOverTakesThePeersWindowAgain(t *testing.T) {
	tr := newStreamTransport(&fakeVideoStream{canSend: true}, nil,
		transport.Config{ChannelID: "restarted-lane"}, Options{FPS: 60, BatchSize: 64})
	var (
		out     = make(chan *packetBuffer, 8)
		conn    *kcpConn
		windows []int
	)
	lane := &dataLane{
		out: out, conn: func() *kcpConn { return conn },
		window: func(segments int) { windows = append(windows, segments) }, name: "restarted-lane",
	}
	for range 2 {
		conn = newKCPConn(out, 8, testEpochHdr(1))
		nameWindow(conn, 512)
		lane.flush(tr, func([]byte) bool { return true })
	}
	if want := []int{512, 512}; !slices.Equal(windows, want) {
		t.Fatalf("over two sessions the lane asked KCP for windows of %v segments, want %v", windows, want)
	}
}
