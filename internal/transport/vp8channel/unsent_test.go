package vp8channel

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sync"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// ai-generated: the whole file.

// agedPayload is one message of the bulk sender: when it was sent, in
// nanoseconds since start, and padding.
const agedPayload = 16 << 10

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
				start = time.Now()
				mu    sync.Mutex
				ages  []time.Duration
			)
			const warmUp, measured = time.Second, 2 * time.Second
			arrived := func(b []byte) {
				if at := time.Since(start); len(b) == agedPayload && at > warmUp {
					mu.Lock()
					ages = append(ages, at-time.Duration(binary.BigEndian.Uint64(b))) //nolint:gosec // our own clock
					mu.Unlock()
				}
			}
			toClient, toServer := newLossyRelay(0, 10*time.Millisecond, 1), newLossyRelay(0, 10*time.Millisecond, 2)
			opts := Options{FPS: 30, BatchSize: 16}
			client := newRelayTestTransport(t, transport.Config{OnData: arrived}, toServer, opts)
			server := newRelayTestTransport(t, transport.Config{
				OnPeerData: func(_ string, b []byte) { arrived(b) },
			}, toClient, opts)
			ctx, cancel := context.WithTimeout(t.Context(), warmUp+measured)
			defer cancel()
			go toClient.run(ctx, client.handleIncomingFrame)
			go toServer.run(ctx, server.handleIncomingFrame)
			if err := client.ConfirmPeer(server.LocalPeerID()); err != nil {
				t.Fatalf("ConfirmPeer: %v", err)
			}
			waitFor(t, 5*time.Second, "the server to see the client", func() bool {
				return server.peers.get(client.localEpochValue()) != nil
			})

			send := client.Send
			if tc.down {
				peer := client.LocalPeerID()
				send = func(b []byte) error { return server.SendTo(peer, b) }
			}
			go func() {
				for ctx.Err() == nil {
					b := make([]byte, agedPayload)
					binary.BigEndian.PutUint64(b, uint64(time.Since(start))) //nolint:gosec // never negative
					if send(b) != nil {
						return
					}
				}
			}()
			<-ctx.Done()

			mu.Lock()
			defer mu.Unlock()
			slices.Sort(ages)
			rate := float64(len(ages)*agedPayload) / measured.Seconds()
			if rate < client.fullRate()/2 {
				t.Errorf("%.0f KiB/s got through of the %.0f the lane can write", rate/1024, client.fullRate()/1024)
			}
			if len(ages) == 0 {
				return
			}
			median := ages[len(ages)/2]
			t.Logf("%.0f of %.0f KiB/s, a message takes %s, the slowest %s",
				rate/1024, client.fullRate()/1024, median.Round(time.Millisecond), ages[len(ages)-1].Round(time.Millisecond))
			if median > 400*time.Millisecond {
				t.Errorf("a message takes %s to the peer on a full lane, want a few frames' time", median)
			}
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
	const warmUp, measured = time.Second, 2 * time.Second
	var (
		start         = time.Now()
		mu            sync.Mutex
		seen          = make(map[uint32]struct{})
		pushed, again int
	)
	toClient, toServer := newLossyRelay(0, 25*time.Millisecond, 1), newLossyRelay(0, 25*time.Millisecond, 2)
	toClient.tap = func(frame []byte) {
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
				_, twice := seen[sn]
				seen[sn] = struct{}{}
				if time.Since(start) < warmUp {
					continue
				}
				pushed++
				if twice {
					again++
				}
			}
		})
	}
	opts := Options{FPS: 60, BatchSize: 64}
	client := newRelayTestTransport(t, transport.Config{OnData: func([]byte) {}}, toServer, opts)
	server := newRelayTestTransport(t, transport.Config{OnPeerData: func(string, []byte) {}}, toClient, opts)
	ctx, cancel := context.WithTimeout(t.Context(), warmUp+measured)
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
	go func() {
		for ctx.Err() == nil {
			if server.SendTo(peer, make([]byte, agedPayload)) != nil {
				return
			}
		}
	}()
	<-ctx.Done()

	mu.Lock()
	defer mu.Unlock()
	t.Logf("%d segments a second of the %.0f the lane can write, %d%% of them again",
		int(float64(pushed)/measured.Seconds()), client.fullRate()/kcpMTU, 100*again/max(pushed, 1))
	if pushed == 0 || again > pushed/10 {
		t.Errorf("%d of %d segments went out again over a path that loses nothing", again, pushed)
	}
}

// pushSNs is the sequence numbers of a KCP packet's pushes.
func pushSNs(segs []byte) []uint32 {
	const kcpSNOff = 12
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
		ack := kcpSegmentAt(kcp.IKCP_CMD_ACK, 1, "")
		binary.LittleEndian.PutUint16(ack[kcpWndOff:], wnd)
		conn.deliver(binary.BigEndian.AppendUint32(ack, crc32.Checksum(ack, crcTable)))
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
