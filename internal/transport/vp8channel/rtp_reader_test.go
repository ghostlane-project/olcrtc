package vp8channel

import (
	"bytes"
	"slices"
	"testing"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// ai-generated: the whole file.

// trackPackets cuts frames into the RTP packets of one track, each frame into
// parts of them, with the carrier's own descriptors.
func trackPackets(c *carrier, seq uint16, parts int, frames ...[]byte) []*rtp.Packet {
	first, middle, last := []byte{vp8FlagStart}, []byte{0}, []byte{0}
	if c != nil && c.dress != nil {
		// Flexible mode with a picture id, as vp9Payloader writes them.
		first = []byte{vp9FlagPictureID | vp9FlagFlexible | vp9FlagBegin, 0x80, 1}
		middle = []byte{vp9FlagPictureID | vp9FlagFlexible, 0x80, 1}
		last = []byte{vp9FlagPictureID | vp9FlagFlexible | vp9FlagEnd, 0x80, 1}
	}
	out := make([]*rtp.Packet, 0, parts*len(frames))
	for _, frame := range frames {
		if c != nil && c.dress != nil {
			frame = slices.Clone(c.dress(nil, frame, false))
		}
		size := (len(frame) + parts - 1) / parts
		for i := range parts {
			head := middle
			switch i {
			case 0:
				head = first
			case parts - 1:
				head = last
			}
			body := frame[min(i*size, len(frame)):min((i+1)*size, len(frame))]
			out = append(out, &rtp.Packet{
				Header:  rtp.Header{SequenceNumber: seq, Marker: i == parts-1},
				Payload: append(slices.Clone(head), body...),
			})
			seq++
		}
	}
	return out
}

// numbered is a frame of the transport whose body is n.
func numbered(n byte) []byte {
	hdr := testEpochHdr(1)
	return append(hdr[:], bytes.Repeat([]byte{n}, 400)...)
}

// TestAWholeFrameDoesNotWaitForTheOneBeforeIt loses a packet in the middle of
// a frame and has it come late, as a repair does. What is whole behind the gap
// is handed on the moment it is, once; the frame with the gap when its packet
// comes; and the position ends behind it all, so that the next packet is in
// order again.
func TestAWholeFrameDoesNotWaitForTheOneBeforeIt(t *testing.T) {
	for _, mime := range []string{webrtc.MimeTypeVP8, webrtc.MimeTypeVP9} {
		t.Run(mime, func(t *testing.T) {
			c, err := carrierFor(mime)
			if err != nil {
				t.Fatal(err)
			}
			r := newTrackReader(c)
			var got []byte
			push := func(pkt *rtp.Packet) []byte {
				got = nil
				r.push(pkt, func(frame []byte) { got = append(got, frame[len(frame)-1]) })
				return got
			}
			// Frames 1 to 6 of four packets each, across the wrap of the
			// sequence numbers.
			const parts, lost = 4, 6 // the third packet of frame 2
			packets := trackPackets(c, 65530, parts,
				numbered(1), numbered(2), numbered(3), numbered(4), numbered(5), numbered(6))
			for i, pkt := range packets[:4*parts] {
				if i == lost {
					continue
				}
				var want []byte
				if frame := i / parts; i%parts == parts-1 && frame != lost/parts {
					want = []byte{byte(frame + 1)}
				}
				if out := push(pkt); !bytes.Equal(out, want) {
					t.Fatalf("packet %d: frames %v, want %v", i, out, want)
				}
			}
			if held := len(r.reorder.held); held != 2 {
				t.Fatalf("%d places held for the rest of one frame and what was handed on behind it, want 2", held)
			}
			// What was handed on is not handed on again.
			for _, pkt := range packets[2*parts : 4*parts] {
				if out := push(pkt); out != nil {
					t.Fatalf("frames %v from packets that had come before", out)
				}
			}
			if out := push(packets[lost]); !bytes.Equal(out, []byte{2}) {
				t.Fatalf("the repair: frames %v, want the one it was missing from", out)
			}
			if held := len(r.reorder.held); held != 0 {
				t.Fatalf("%d held with nothing missing", held)
			}
			for i, pkt := range packets[4*parts:] {
				want := i%parts == parts-1
				if out := push(pkt); (len(out) == 1) != want {
					t.Fatalf("packet %d in order again: frames %v", i, out)
				}
			}
		})
	}
}

// TestFramesAreMadeWholeInAnyOrder brings the packets behind a gap in every
// order there is: each frame comes out once, when the last of its packets is
// in, and what is held between two of them is one run.
func TestFramesAreMadeWholeInAnyOrder(t *testing.T) {
	packets := trackPackets(nil, 100, 2, numbered(1), numbered(2), numbered(3), numbered(4))
	behind := []int{3, 4, 5, 6} // the end of frame 2, frame 3 and the start of 4
	permute(behind, func(order []int) {
		r := newTrackReader(nil)
		var frames []byte
		push := func(i int) {
			r.push(packets[i], func(frame []byte) { frames = append(frames, frame[len(frame)-1]) })
		}
		push(0)
		push(1)
		for _, i := range order {
			push(i)
		}
		if want := []byte{1, 3}; !bytes.Equal(frames, want) {
			t.Fatalf("%v: frames %v before the repair, want %v", order, frames, want)
		}
		push(2)
		push(7)
		if want := []byte{1, 3, 2, 4}; !bytes.Equal(frames, want) {
			t.Fatalf("%v: frames %v, want %v", order, frames, want)
		}
		if len(r.reorder.held) != 0 {
			t.Fatalf("%v: %d held with nothing missing", order, len(r.reorder.held))
		}
	})
}

// TestTheGapsOfAnotherFrameAreGivenUpInTheirOrder: more gaps than one are open
// at a time now that frames pass them. Each is given up at its own age, so a
// frame repaired within the hold comes through whatever was lost before it,
// and a window of gaps gives up the oldest.
func TestTheGapsOfAnotherFrameAreGivenUpInTheirOrder(t *testing.T) {
	const parts = 2
	frames := make([][]byte, 0, 4*reorderWindow)
	for n := range cap(frames) {
		frames = append(frames, numbered(byte(n)))
	}
	packets := trackPackets(nil, 0, parts, frames...)
	r := newTrackReader(nil)
	count := 0
	push := func(i int) { r.push(packets[i], func([]byte) { count++ }) }
	push(0)
	push(1)
	// Every other frame loses its first packet: a held one and a run for
	// each, so the window is full after half as many frames.
	for n := 1; n < len(frames); n++ {
		if n%2 == 0 {
			push(parts * n)
		}
		push(parts*n + 1)
		if held := len(r.reorder.held); held > reorderWindow {
			t.Fatalf("frame %d: %d held, want %d at most", n, held, reorderWindow)
		}
	}
	if want := len(frames) / 2; count != want {
		t.Fatalf("%d frames came through, want the %d that lost nothing", count, want)
	}
	if held := len(r.reorder.held); held < reorderWindow-1 {
		t.Fatalf("%d held: gaps were given up with room to spare", held)
	}
	// The newest gap is still open for its repair, the oldest is not.
	before := count
	push(parts * (len(frames) - 1))
	if count != before+1 {
		t.Fatal("the last frame's repair brought nothing")
	}
	push(parts)
	if count != before+1 {
		t.Fatal("a repair for a gap given up long ago brought a frame")
	}
}

// TestAFrameLongerThanTheTransportsWaitsItsTurn: only the transport's own
// frames are handed on behind a gap, the longest it writes included; another
// publisher's come in their order.
func TestAFrameLongerThanTheTransportsWaitsItsTurn(t *testing.T) {
	const parts = 60
	own := append(numbered(2), make([]byte, defaultMaxPayloadSize-len(numbered(2)))...)
	video := append(numbered(3), make([]byte, maxPassedOnFrame-len(numbered(3)))...)
	packets := trackPackets(nil, 0, parts, numbered(1), own, video)
	r := newTrackReader(nil)
	var sizes []int
	push := func(pkt *rtp.Packet) { r.push(pkt, func(frame []byte) { sizes = append(sizes, len(frame)) }) }
	push(packets[0])
	for _, pkt := range packets[2:] {
		push(pkt)
	}
	if want := []int{len(own)}; !slices.Equal(sizes, want) {
		t.Fatalf("frames of %v bytes passed the gap, want the transport's of %v alone", sizes, want)
	}
	push(packets[1])
	if want := []int{len(own), len(numbered(1)), len(video)}; !slices.Equal(sizes, want) {
		t.Fatalf("frames of %v bytes, want %v", sizes, want)
	}
}

// permute calls fn with every order of items.
func permute(items []int, fn func([]int)) {
	var walk func(k int)
	walk = func(k int) {
		if k == len(items) {
			fn(items)
			return
		}
		for i := k; i < len(items); i++ {
			items[k], items[i] = items[i], items[k]
			walk(k + 1)
			items[k], items[i] = items[i], items[k]
		}
	}
	walk(0)
}
