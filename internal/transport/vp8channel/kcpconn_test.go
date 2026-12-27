package vp8channel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net"
	"sync"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	runtimecfg "github.com/openlibrecommunity/olcrtc/internal/runtime"
)

func TestKCPConnReadWriteDeadlinesAndClose(t *testing.T) {
	out := make(chan *packetBuffer, 1)
	hdr := testEpochHdr(9)
	conn := newKCPConn(out, 1, hdr)

	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetDeadline() error = %v", err)
	}
	if conn.LocalAddr().String() != "127.0.0.1:1" {
		t.Fatalf("LocalAddr() = %v", conn.LocalAddr())
	}

	n, err := conn.WriteTo([]byte("payload"), nil)
	if err != nil || n != len("payload") {
		t.Fatalf("WriteTo() = (%d, %v), want payload length", n, err)
	}
	wire := <-out
	// Wire layout is [epoch header][KCP packet][CRC32(packet)].
	body := wire.data[epochHdrLen : len(wire.data)-wireCRCLen]
	if !bytes.Equal(wire.data[:epochHdrLen], hdr[:]) || string(body) != "payload" {
		t.Fatalf("wire packet = %v", wire.data)
	}
	wire.release()

	// deliver expects the CRC trailer WriteTo appends; build it the same way.
	incoming := append([]byte("incoming"), make([]byte, wireCRCLen)...)
	binary.BigEndian.PutUint32(incoming[len("incoming"):], crc32.Checksum([]byte("incoming"), crcTable))
	conn.deliver(incoming)
	buf := make([]byte, 64)
	n, addr, err := conn.ReadFrom(buf)
	if err != nil || addr == nil || string(buf[:n]) != "incoming" {
		t.Fatalf("ReadFrom() = (%d, %v, %v), payload %q", n, addr, err, buf[:n])
	}

	// A corrupted packet (CRC mismatch) must be dropped, not delivered.
	corrupt := append([]byte("incoming"), make([]byte, wireCRCLen)...)
	binary.BigEndian.PutUint32(corrupt[len("incoming"):], 0xDEADBEEF)
	conn.deliver(corrupt)
	if len(conn.in) != 0 {
		t.Fatalf("corrupt packet was delivered, in-queue len = %d", len(conn.in))
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if _, _, err := conn.ReadFrom(buf); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ReadFrom() error = %v, want net.ErrClosed", err)
	}

	closedWrite := newKCPConn(make(chan *packetBuffer), 1, hdr)
	_ = closedWrite.Close()
	if _, err := closedWrite.WriteTo([]byte("x"), nil); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("WriteTo() error = %v, want net.ErrClosed", err)
	}
}

func TestKCPConnTimeouts(t *testing.T) {
	conn := newKCPConn(make(chan *packetBuffer), 1, testEpochHdr(1))
	if err := conn.SetReadDeadline(time.Now().Add(-time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v", err)
	}
	buf := make([]byte, 4)
	if _, _, err := conn.ReadFrom(buf); err == nil {
		t.Fatal("ReadFrom() unexpectedly succeeded")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("ReadFrom() error = %T %v, want timeout net.Error", err, err)
		}
	}

	if err := conn.SetWriteDeadline(time.Now().Add(-time.Millisecond)); err != nil {
		t.Fatalf("SetWriteDeadline() error = %v", err)
	}
	if _, err := conn.WriteTo([]byte("x"), nil); err == nil {
		t.Fatal("WriteTo() unexpectedly succeeded")
	}
}

func TestKCPConnInboundPoolConcurrentIntegrity(t *testing.T) {
	const (
		writers   = 8
		perWriter = 100
		total     = writers * perWriter
	)
	conn := newKCPConn(make(chan *packetBuffer, 1), total, testEpochHdr(1))
	got := make([]bool, total)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 8)
		for range total {
			n, _, err := conn.ReadFrom(buf)
			if err != nil {
				t.Errorf("ReadFrom() error = %v", err)
				return
			}
			if n != len(buf) {
				t.Errorf("ReadFrom() length = %d", n)
				return
			}
			idx := int(binary.BigEndian.Uint32(buf[:4]))*perWriter + int(binary.BigEndian.Uint32(buf[4:]))
			if idx < 0 || idx >= total || got[idx] {
				t.Errorf("unexpected packet index %d", idx)
				return
			}
			got[idx] = true
		}
	}()

	var wg sync.WaitGroup
	wg.Add(writers)
	for writer := range writers {
		go func() {
			defer wg.Done()
			for seq := range perWriter {
				wire := make([]byte, 8+wireCRCLen)
				binary.BigEndian.PutUint32(wire[:4], uint32(writer)) //nolint:gosec // bounded fixture
				binary.BigEndian.PutUint32(wire[4:8], uint32(seq))
				binary.BigEndian.PutUint32(wire[8:], crc32.Checksum(wire[:8], crcTable))
				conn.deliver(wire)
			}
		}()
	}
	wg.Wait()
	<-readDone
	for idx, seen := range got {
		if !seen {
			t.Fatalf("packet %d was not delivered", idx)
		}
	}
}

func TestPacketBufferPoolClassesAndDropsOversized(t *testing.T) {
	var pools [4]sync.Pool
	first := acquirePacketBuffer(&pools, 1400)
	if cap(first.data) != 1536 || first.pool == nil {
		t.Fatalf("pooled packet = cap %d pool %p", cap(first.data), first.pool)
	}
	first.release()
	second := acquirePacketBuffer(&pools, 1400)
	if cap(second.data) != 1536 || second.pool == nil {
		t.Fatalf("second pooled packet = cap %d pool %p", cap(second.data), second.pool)
	}
	second.release()

	oversized := acquirePacketBuffer(&pools, 2048)
	if oversized.pool != nil {
		t.Fatal("oversized packet retained a pool owner")
	}
	oversized.release()
}

// Two KCP sessions run per transport, so 4096 segments each way are 18 MB of
// the 50 an iOS packet tunnel extension is allowed for everything it does.
func TestKcpWindowShrinksForAConstrainedHost(t *testing.T) {
	t.Cleanup(func() { runtimecfg.ResetBufferProfileForTest() })

	if rcv := kcpRcvWindow(); rcv != kcpRcvWnd {
		t.Fatalf("server receive window = %d, want %d", rcv, kcpRcvWnd)
	}

	if snd := kcpSendWindow(false); snd != kcpSndWnd {
		t.Fatalf("server send window = %d, want %d", snd, kcpSndWnd)
	}

	runtimecfg.UseConstrainedBuffers()
	rcv := kcpRcvWindow()
	if rcv != kcpConstrainedRcvWnd {
		t.Fatalf("constrained receive window = %d, want %d", rcv, kcpConstrainedRcvWnd)
	}
	if snd := kcpSendWindow(false); snd != kcpConstrainedSndWnd {
		t.Fatalf("constrained send window = %d, want %d", snd, kcpConstrainedSndWnd)
	}
	const segment = kcpMTU
	if got := rcv * segment; got > 2*1024*1024 {
		t.Fatalf("constrained receive window is %d bytes per direction, too much for a 50 MB process", got)
	}
}

// TestKCPConnTakesNumbersOnlyFromItsOwnConversation: anyone in the room can send
// a packet that opens like one of the peer's, and KCP drops one of another
// conversation. A conn that took its numbers all the same thought every push
// answered, and the lane's window stood as it was for the rest of the session.
//
// ai-generated: the whole test.
func TestKCPConnTakesNumbersOnlyFromItsOwnConversation(t *testing.T) {
	conn := newKCPConn(make(chan *packetBuffer, 4), 8, testEpochHdr(1))
	conn.noteSent(kcpSegmentAt(kcp.IKCP_CMD_PUSH, 1000, "x")) // number 0
	conn.delivery.count(1000, delivery{pushes: 1})
	type numbers struct {
		heard, counted            bool
		underway, window, longest int64
	}
	for _, c := range []struct {
		name      string
		conv, una uint32
		want      numbers
	}{
		{"of another conversation", kcpConvID + 1, 1, numbers{underway: 1}},
		{
			"that waits for what never went out", kcpConvID, 5000,
			numbers{heard: true, counted: true, underway: 1, window: 900, longest: kcp.IKCP_OVERHEAD},
		},
		{"of its own", kcpConvID, 1, numbers{heard: true, counted: true, window: 900, longest: kcp.IKCP_OVERHEAD}},
	} {
		packet := kcpSegmentAt(kcp.IKCP_CMD_ACK, 1000, "")
		binary.LittleEndian.PutUint32(packet, c.conv)
		binary.LittleEndian.PutUint16(packet[kcpWndOff:], 900)
		binary.LittleEndian.PutUint32(packet[kcpUNAOff:], c.una)
		conn.deliver(binary.BigEndian.AppendUint32(packet, crc32.Checksum(packet, crcTable)))
		got := numbers{
			heard: conn.lastAck.Load() != 0, counted: conn.delivery.newestAck != 0,
			underway: int64(conn.underway()), window: conn.peerWindow.Load(), longest: conn.longest.Load(),
		}
		if got != c.want {
			t.Fatalf("after a packet %s the conn holds %+v, want %+v", c.name, got, c.want)
		}
	}
}

// windowNamed is the receive window rt names in its answer to push number sn, of
// so many bytes.
func windowNamed(t *testing.T, rt *kcpRuntime, answers chan *packetBuffer, sn uint32, length int) int {
	t.Helper()
	push := make([]byte, length) // of empty messages
	binary.LittleEndian.PutUint32(push, kcpConvID)
	push[kcpCmdOff] = kcp.IKCP_CMD_PUSH
	binary.LittleEndian.PutUint16(push[kcpWndOff:], 1024)
	binary.LittleEndian.PutUint32(push[kcpSNOff:], sn)
	binary.LittleEndian.PutUint32(push[kcpLenOff:], uint32(length-kcp.IKCP_OVERHEAD)) //nolint:gosec // test sizes
	rt.deliver(binary.BigEndian.AppendUint32(push, crc32.Checksum(push, crcTable)))
	select {
	case packet := <-answers:
		return int(binary.LittleEndian.Uint16(packet.data[epochHdrLen+kcpWndOff:]))
	case <-time.After(5 * time.Second):
		t.Fatalf("no answer to packet %d", sn)
		return 0
	}
}

// TestAConstrainedHostNamesAnOlderPeerHalfTheWindow: a peer from before the
// lanes had a rule for their window keeps under way all it is named. What it is
// shows in the length of its packets.
//
// ai-generated: the whole test.
func TestAConstrainedHostNamesAnOlderPeerHalfTheWindow(t *testing.T) {
	t.Cleanup(func() { runtimecfg.ResetBufferProfileForTest() })
	type step struct{ length, want int }
	for _, c := range []struct {
		name  string
		data  bool
		steps []step
	}{
		{"a server's data", true, []step{{100, kcpRcvWnd}, {1400, kcpRcvWnd}}},
		{"a constrained host's control plane", false, []step{{100, kcpConstrainedRcvWnd}}},
		{"its data", true, []step{
			{100, kcpOldPeerRcvWnd},
			{kcpMTU, kcpConstrainedRcvWnd},
			{200, kcpConstrainedRcvWnd},
			{1400, kcpOldPeerRcvWnd},
			{kcpMTU, kcpOldPeerRcvWnd},
		}},
	} {
		out := make(chan *packetBuffer, 64)
		answers := out
		var acks chan *packetBuffer
		if c.data {
			acks = make(chan *packetBuffer, 64)
			answers = acks
		}
		rt, err := startKCPAcks(out, acks, nil, testEpochHdr(1), 0)
		if err != nil {
			t.Fatal(err)
		}
		sn := uint32(0)
		for _, s := range c.steps {
			// The answer to the packet that tells may still name the window of
			// before, so it is asked for again. What is not read yet takes room.
			windowNamed(t, rt, answers, sn, s.length)
			if got := windowNamed(t, rt, answers, sn+1, 100); got > s.want || got < s.want-8 {
				t.Errorf("%s: %d segments named after a packet of %d bytes, want %d", c.name, got, s.length, s.want)
			}
			sn += 2
		}
		rt.close()
		runtimecfg.UseConstrainedBuffers() // for the next ones
	}
}

// A paced writer turns the send window into standing queue, so it follows the
// ceiling; an unpaced one keeps whatever its profile allows (olcrtc#26).
// ai-generated: the whole test.
func TestKcpSendWindowFollowsThePacedCeiling(t *testing.T) {
	t.Cleanup(func() { runtimecfg.ResetBufferProfileForTest() })

	if snd := kcpSendWindow(true); snd != kcpPacedSndWnd {
		t.Fatalf("paced send window = %d, want %d", snd, kcpPacedSndWnd)
	}
	if kcpSendWindow(true) >= kcpSendWindow(false) {
		t.Fatalf("paced window %d is not smaller than the unpaced %d", kcpSendWindow(true), kcpSendWindow(false))
	}

	runtimecfg.UseConstrainedBuffers()
	if snd := kcpSendWindow(true); snd > kcpConstrainedSndWnd {
		t.Fatalf("paced window on a constrained host = %d, above its profile's %d", snd, kcpConstrainedSndWnd)
	}
}
