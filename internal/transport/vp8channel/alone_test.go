package vp8channel

// ai-generated: the whole file.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"slices"
	"testing"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	kcp "github.com/xtaci/kcp-go/v5"
)

// aloneCarrier is one codec with what cuts its samples and what reads them.
type aloneCarrier struct {
	name string
	*carrier
	payloader rtp.Payloader
}

func aloneCarriers(t *testing.T) []aloneCarrier {
	t.Helper()
	out := []aloneCarrier{
		{name: "VP8", payloader: &vp8Payloader{pictureID: 0x1234}},
		{name: "VP9", payloader: newVP9Payloader()},
	}
	for i, mime := range []string{webrtc.MimeTypeVP8, webrtc.MimeTypeVP9} {
		c, err := carrierFor(mime)
		if err != nil {
			t.Fatal(err)
		}
		out[i].carrier = c
	}
	return out
}

// send is a frame on the wire: dressed for the codec, cut, numbered from seq.
func (c aloneCarrier) send(t *testing.T, seq uint16, frame []byte) []*rtp.Packet {
	t.Helper()
	if c.dress != nil {
		frame = c.dress(nil, frame, false)
	}
	payloads := c.payloader.Payload(pionVideoMTU, frame)
	out := make([]*rtp.Packet, len(payloads))
	for i, payload := range payloads {
		if len(payload) > pionVideoMTU {
			t.Fatalf("packet %d of %d is %d bytes, over the %d it was given", i, len(payloads), len(payload), pionVideoMTU)
		}
		out[i] = &rtp.Packet{
			Header:  rtp.Header{SequenceNumber: seq + uint16(i), Marker: i == len(payloads)-1},
			Payload: payload,
		}
	}
	return out
}

// share is what a packet carries of its frame.
func (c aloneCarrier) share(t *testing.T, pkt *rtp.Packet) []byte {
	t.Helper()
	var depacketizer rtp.Depacketizer = &codecs.VP8Packet{}
	if c.name == "VP9" {
		depacketizer = &codecs.VP9Packet{}
	}
	share, err := depacketizer.Unmarshal(pkt.Payload)
	if err != nil {
		t.Fatal(err)
	}
	return share
}

// kcpEntry is a KCP packet of size bytes with n in it, and its checksum.
func kcpEntry(n, size int) []byte {
	body := kcpSegments(bytes.Repeat([]byte{byte(n)}, size-kcp.IKCP_OVERHEAD), kcp.IKCP_CMD_PUSH) //nolint:gosec // a filler
	return binary.BigEndian.AppendUint32(body, crc32.Checksum(body, crcTable))
}

func datagramEntry(n, size int) []byte {
	return append(datagramMagic[:len(datagramMagic):len(datagramMagic)], bytes.Repeat([]byte{byte(n)}, size)...) //nolint:gosec // a filler
}

func batchFrame(magic [4]byte, entries ...[]byte) []byte {
	payload := slices.Clone(magic[:])
	for _, entry := range entries {
		payload = appendBatchPacket(payload, entry)
	}
	return frameOf(9, 8, 7, payload)
}

// entriesOf reads a frame as the transport does and names its entries by the
// last byte before the checksum, which kcpEntry and datagramEntry fill.
func entriesOf(t *testing.T, frame []byte) [][]byte {
	t.Helper()
	token, src, dst, ok := parseEpochHeader(frame)
	if !ok || token != 9 || src != 8 || dst != 7 {
		t.Fatalf("a frame for %d from %d with token %d, read: %v", dst, src, token, ok)
	}
	if packets, ok := splitDatagramBatchPayload(frame[epochHdrLen:]); ok {
		return packets
	}
	var out [][]byte
	splitKCPPayload(frame[epochHdrLen:], func(entry []byte) { out = append(out, entry) })
	return out
}

// received is every entry a reader of the track gets from the packets.
func (c aloneCarrier) received(t *testing.T, packets []*rtp.Packet) [][]byte {
	t.Helper()
	reader := newTrackReader(c.carrier)
	var out [][]byte
	for _, pkt := range packets {
		reader.push(pkt, func(frame []byte) {
			for _, entry := range entriesOf(t, frame) {
				out = append(out, slices.Clone(entry))
			}
		})
	}
	return out
}

func fullKCPFrame() [][]byte {
	entries := make([][]byte, 0, 60)
	for n := range 60 {
		size := kcpMTU
		if n%9 == 0 { // what only answers the peer is short
			size = 2 * kcp.IKCP_OVERHEAD
		}
		entries = append(entries, kcpEntry(n, size))
	}
	return entries[:min(len(entries), 53)]
}

// TestALostPacketCostsWhatWasInIt loses each packet of a full frame in turn.
// The ones in front of it are read the moment they arrive and the ones behind
// it when the next frame begins, and the KCP packets in the lost one are all
// that is missing. With a gap in front of the frame it is the same.
func TestALostPacketCostsWhatWasInIt(t *testing.T) {
	datagrams := make([][]byte, 0, 40)
	for n := range 40 {
		datagrams = append(datagrams, datagramEntry(n, 1100-n*7))
	}
	for _, kind := range []struct {
		name    string
		magic   [4]byte
		entries [][]byte
	}{{"KCP", kcpBatchMagic, fullKCPFrame()}, {"datagrams", datagramBatchMagic, datagrams}} {
		for _, c := range aloneCarriers(t) {
			t.Run(kind.name+" in "+c.name, func(t *testing.T) {
				packets := c.send(t, 65500, batchFrame(kind.magic, kind.entries...))
				if len(packets) < 30 {
					t.Fatalf("a full frame went out in %d packets", len(packets))
				}
				if got := c.received(t, packets); !slices.EqualFunc(got, kind.entries, bytes.Equal) {
					t.Fatalf("%d entries of %d came with nothing lost, or not as they were", len(got), len(kind.entries))
				}
				next := kcpEntry(200, 40)
				after := c.send(t, 65500+uint16(len(packets)), batchFrame(kcpBatchMagic, next))[0] //nolint:gosec // test sizes
				for lost := range packets {
					in := c.received(t, packets[lost:lost+1])
					if len(in) > 3 {
						t.Fatalf("packet %d holds %d entries, a lost one is to cost less", lost, len(in))
					}
					for _, gap := range []bool{false, true} {
						reader := newTrackReader(c.carrier)
						if gap { // a packet that is still missing from an earlier frame
							reader.reorder.started, reader.reorder.nextSeq = true, 65490
						}
						var got [][]byte
						push := func(pkt *rtp.Packet) int {
							before := len(got)
							reader.push(pkt, func(frame []byte) {
								for _, entry := range entriesOf(t, frame) {
									got = append(got, slices.Clone(entry))
								}
							})
							return len(got) - before
						}
						for i, pkt := range packets {
							want := len(c.received(t, packets[i:i+1]))
							if i > lost && (lost > 0 || gap) {
								want = 0
							}
							if i == lost {
								continue
							}
							if n := push(pkt); n != want {
								t.Fatalf("packet %d lost, a gap in front %v: %d entries were read when packet %d came, want %d",
									lost, gap, n, i, want)
							}
						}
						push(after)
						want := slices.DeleteFunc(slices.Clone(kind.entries), func(entry []byte) bool {
							return slices.ContainsFunc(in, func(gone []byte) bool { return bytes.Equal(gone, entry) })
						})
						want = append(want, next)
						if !slices.EqualFunc(got, want, bytes.Equal) {
							t.Fatalf("packet %d lost with %d entries, a gap in front %v: %d of the other %d came, or not in their order",
								lost, len(in), gap, len(got), len(want))
						}
					}
				}
			})
		}
	}
}

// TestAShuffledFrameIsReadInItsOrder: what reorders the packets of a frame is
// the way, and none of them is lost. Read as they came they would be answered
// so, and KCP takes a packet for lost when later ones are answered first: a
// fifth of a full lane went out twice in a laboratory room that shuffles every
// frame, and it carried 15 Mbit/s of its 28.
func TestAShuffledFrameIsReadInItsOrder(t *testing.T) {
	random := rand.New(rand.NewSource(2)) //nolint:gosec // a repeatable shuffle
	for _, c := range aloneCarriers(t) {
		for _, gap := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, a gap in front %v", c.name, gap), func(t *testing.T) {
				reader := newTrackReader(c.carrier)
				seq := uint16(65300)
				reader.reorder.started, reader.reorder.nextSeq = true, seq
				if gap {
					seq++
				}
				var got [][]byte
				want := make([][]byte, 0, 6*len(fullKCPFrame()))
				for f := range 6 {
					entries := fullKCPFrame()
					for i := range entries {
						entries[i] = kcpEntry(f*len(entries)+i, len(entries[i]))
					}
					want = append(want, entries...)
					packets := c.send(t, seq, batchFrame(kcpBatchMagic, entries...))
					seq += uint16(len(packets)) //nolint:gosec // test sizes
					random.Shuffle(len(packets), func(i, j int) { packets[i], packets[j] = packets[j], packets[i] })
					for _, pkt := range packets {
						reader.push(pkt, func(frame []byte) {
							for _, entry := range entriesOf(t, frame) {
								got = append(got, slices.Clone(entry))
							}
						})
					}
					if len(got) != len(want) {
						t.Fatalf("frame %d is here and %d of its entries are not", f, len(want)-len(got))
					}
				}
				if !slices.EqualFunc(got, want, bytes.Equal) {
					t.Fatal("the entries did not come in the order they were sent in")
				}
			})
		}
	}
}

// TestPacketsReadAloneInAnyOrder hands the packets of a few frames over
// shuffled, some of them twice: every entry comes, once.
func TestPacketsReadAloneInAnyOrder(t *testing.T) {
	random := rand.New(rand.NewSource(1)) //nolint:gosec // a repeatable shuffle
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			var packets []*rtp.Packet
			want := make([][]byte, 0, 80)
			seq := uint16(65400)
			for range 4 {
				entries := fullKCPFrame()[:20]
				for i := range entries {
					entries[i] = kcpEntry(len(want)+i, 40+random.Intn(kcpMTU-40))
				}
				want = append(want, entries...)
				sent := c.send(t, seq, batchFrame(kcpBatchMagic, entries...))
				seq += uint16(len(sent)) //nolint:gosec // test sizes
				packets = append(packets, sent...)
			}
			packets = append(packets, packets[7], packets[21])
			random.Shuffle(len(packets)-1, func(i, j int) {
				packets[i+1], packets[j+1] = packets[j+1], packets[i+1]
			})
			got := c.received(t, packets)
			slices.SortFunc(got, bytes.Compare)
			slices.SortFunc(want, bytes.Compare)
			if !slices.EqualFunc(got, want, bytes.Equal) {
				t.Fatalf("%d entries came of %d, or not each once", len(got), len(want))
			}
		})
	}
}

// TestWholeFrameReadersFindTheSameBatch puts the packets of a frame together
// the way a reader does that knows nothing of reading them alone. The batch it
// finds has the frame's address between its entries, and both what takes KCP
// packets and what takes datagrams pass over that.
func TestWholeFrameReadersFindTheSameBatch(t *testing.T) {
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			entries := fullKCPFrame()
			var whole []byte
			packets := c.send(t, 1, batchFrame(kcpBatchMagic, entries...))
			for _, pkt := range packets {
				whole = append(whole, c.share(t, pkt)...)
			}
			if c.dress != nil {
				whole = vp9Undress(whole)
			}
			if len(whole) > maxPassedOnFrame {
				t.Fatalf("the frame is %d bytes, a reader hands on %d behind a gap", len(whole), maxPassedOnFrame)
			}
			var got [][]byte
			addresses := 0
			for _, entry := range entriesOf(t, whole) {
				if len(entry) != addressLen+wireCRCLen {
					got = append(got, entry)
					continue
				}
				addresses++
				body := entry[:len(entry)-wireCRCLen]
				if crc32.Checksum(body, crcTable) != binary.BigEndian.Uint32(entry[len(body):]) {
					t.Fatal("the address has no checksum of its own: a reader would count it as damaged")
				}
				session := kcp.NewKCP(kcpConvID, func([]byte, int) {})
				if session.Input(body, kcp.IKCP_PACKET_REGULAR, true) >= 0 {
					t.Fatal("KCP took the address for a segment")
				}
				if _, ok := splitDatagramPayload(entry); ok {
					t.Fatal("the address passed for a datagram")
				}
			}
			if addresses != len(packets)-1 {
				t.Fatalf("%d addresses in %d packets, want one in each but the first", addresses, len(packets))
			}
			if !slices.EqualFunc(got, entries, bytes.Equal) {
				t.Fatalf("%d entries of %d, or not as they were", len(got), len(entries))
			}
		})
	}
}

// TestAFrameCutWhereAPacketIsFullIsReadWhole is a sender whose KCP packets are
// longer than an RTP packet holds, as they were before a batch was cut between
// them: its frame comes in one piece, with the last packet.
func TestAFrameCutWhereAPacketIsFullIsReadWhole(t *testing.T) {
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			entries := make([][]byte, 0, 40)
			for n := range 40 {
				entries = append(entries, kcpEntry(n, 1400))
			}
			packets := c.send(t, 10, batchFrame(kcpBatchMagic, entries...))
			if got := c.received(t, packets[:len(packets)-1]); len(got) != 0 {
				t.Fatalf("%d entries were read before the frame was whole", len(got))
			}
			if got := c.received(t, packets); !slices.EqualFunc(got, entries, bytes.Equal) {
				t.Fatalf("%d entries of %d, or not as they were", len(got), len(entries))
			}
		})
	}
}

// TestAFirstPacketFullToAnEntrysEnd is the same sender when its first packet
// happens to be full just where an entry ends: that entry is read early, and
// the frame is still put together.
func TestAFirstPacketFullToAnEntrysEnd(t *testing.T) {
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			probe := c.send(t, 1, batchFrame(kcpBatchMagic, kcpEntry(1, 1400), kcpEntry(2, 1400)))
			reader, room := newTrackReader(c.carrier), 0
			reader.push(probe[0], func([]byte) { t.Fatal("the probe's first packet ends inside an entry") })
			switch state := reader.inOrder.(type) {
			case *vp8FrameState:
				room = len(state.frameBuf) - epochHdrLen
			case *vp9FrameState:
				room = len(state.frameBuf) - len(vp9Head) - addressLen
			}
			first := kcpEntry(1, room-len(kcpBatchMagic)-batchLenLen-wireCRCLen)
			second := kcpEntry(2, 1400)
			got := c.received(t, c.send(t, 1, batchFrame(kcpBatchMagic, first, second)))
			if want := [][]byte{first, first, second}; !slices.EqualFunc(got, want, bytes.Equal) {
				t.Fatalf("%d entries came, want the first at once and both with the frame", len(got))
			}
		})
	}
}

// recut is a frame as a relay forwards it that puts frames together and cuts
// them into packets of its own size.
func (c aloneCarrier) recut(t *testing.T, packets []*rtp.Packet, size int) []*rtp.Packet {
	t.Helper()
	whole := make([]byte, 0, len(packets)*pionVideoMTU)
	for _, pkt := range packets {
		whole = append(whole, c.share(t, pkt)...)
	}
	out := make([]*rtp.Packet, 0, len(whole)/size+1)
	for start := 0; start < len(whole); start += size {
		end := min(start+size, len(whole))
		first, last := start == 0, end == len(whole)
		descriptor := []byte{0x80, 0x80, 0x85, 0xcd}
		if first {
			descriptor[0] |= vp8FlagStart
		}
		if c.name == "VP9" {
			descriptor = []byte{vp9FlagPictureID | vp9FlagFlexible | vp9FlagNotRef, 0x85, 0xcd}
			if first {
				descriptor[0] |= vp9FlagBegin
			}
			if last {
				descriptor[0] |= vp9FlagEnd
			}
		}
		seq := packets[0].SequenceNumber + uint16(len(out)) //nolint:gosec // test sizes
		out = append(out, &rtp.Packet{
			Header:  rtp.Header{SequenceNumber: seq, Marker: last},
			Payload: append(descriptor, whole[start:end]...),
		})
	}
	return out
}

// missing is the first entry that a reader does not get from the packets, or
// -1; some may come twice. With a gap, a packet from before them is missing.
func (c aloneCarrier) missing(t *testing.T, packets []*rtp.Packet, gap bool, entries [][]byte) int {
	t.Helper()
	reader := newTrackReader(c.carrier)
	if gap {
		reader.reorder.started, reader.reorder.nextSeq = true, packets[0].SequenceNumber-1
	}
	came := make([]bool, len(entries))
	for _, pkt := range packets {
		reader.push(pkt, func(frame []byte) {
			for _, entry := range entriesOf(t, frame) {
				at := slices.IndexFunc(entries, func(e []byte) bool { return bytes.Equal(e, entry) })
				if at >= 0 {
					came[at] = true
				} else if len(entry) != addressLen+wireCRCLen {
					t.Fatalf("an entry of %d bytes came that was not sent", len(entry))
				}
			}
		})
	}
	return slices.Index(came, false)
}

// TestARelayThatCutsFramesAnew: VK Teams' relay forwards whole frames in
// packets of its own size. Where one of its cuts falls on one of ours, a
// packet opens with the frame's address and is still only a part of it. Read
// alone it took the rest of its frame along, and so did every repeat of that
// frame, which is cut in the same places: a download in a room there stood
// still for up to ten seconds. Whatever the relay's size, every entry comes.
func TestARelayThatCutsFramesAnew(t *testing.T) {
	entries := fullKCPFrame()
	short := [][]byte{kcpEntry(90, 60), kcpEntry(91, 60)}
	entries = slices.Insert(entries, 20, short...)
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			sent := c.send(t, 100, batchFrame(kcpBatchMagic, entries...))
			onOurs := 0
			for size := 300; size <= pionVideoMTU; size++ {
				packets := c.recut(t, sent, size)
				if slices.ContainsFunc(packets[1:], func(pkt *rtp.Packet) bool {
					return opensWithAddress(c.share(t, pkt))
				}) {
					onOurs++
				}
				for _, gap := range []bool{false, true} {
					if at := c.missing(t, packets, gap, entries); at >= 0 {
						t.Fatalf("cut every %d bytes, a gap in front %v: entry %d of %d did not come",
							size, gap, at, len(entries))
					}
				}
			}
			if onOurs < 20 {
				t.Fatalf("with %d sizes a cut fell on one of ours: the test shows little", onOurs)
			}
		})
	}
}

// TestARelayThatCutsOutOneOfOurPackets is the same relay when two of its cuts
// fall on ours, one after the other. That packet can be read alone and the
// others of its frame cannot: they need it.
func TestARelayThatCutsOutOneOfOurPackets(t *testing.T) {
	const size = 690
	for _, c := range aloneCarriers(t) {
		t.Run(c.name, func(t *testing.T) {
			// Our first packet, the second to twice the relay's size, the
			// third as long as the relay's, and two more.
			around := addressEntryLen + batchLenLen + wireCRCLen
			first := kcpEntry(1, 700)
			begin := len(c.share(t, c.send(t, 1, batchFrame(kcpBatchMagic, first, kcpEntry(2, 1100)))[0]))
			entries := [][]byte{
				first, kcpEntry(2, 2*size-begin-around), kcpEntry(3, size-around), kcpEntry(4, 1000), kcpEntry(5, 1000),
			}
			packets := c.recut(t, c.send(t, 1, batchFrame(kcpBatchMagic, entries...)), size)
			for i, pkt := range packets {
				if alone := readsAlone(c.share(t, pkt)); alone != (i == 2) {
					t.Fatalf("packet %d of %d can be read alone: %v", i, len(packets), alone)
				}
			}
			for _, gap := range []bool{false, true} {
				if at := c.missing(t, packets, gap, entries); at >= 0 {
					t.Fatalf("a gap in front %v: entry %d of %d did not come", gap, at, len(entries))
				}
			}
		})
	}
}

// TestAKeyframeIsCutWithinItsPackets: a VP9 keyframe is padded in front of its
// batch, so a short one's entries start behind the first packet. Whatever its
// length, no packet is longer than one may be and every entry comes.
func TestAKeyframeIsCutWithinItsPackets(t *testing.T) {
	c := aloneCarriers(t)[1]
	keyframe := c
	dressed := *c.carrier
	dressed.dress = func(dst, frame []byte, _ bool) []byte { return c.dress(dst, frame, true) }
	keyframe.carrier = &dressed
	for size := 30; size <= kcpMTU; size += 7 {
		for count := 1; count <= 3; count++ {
			entries := make([][]byte, count)
			for i := range entries {
				entries[i] = kcpEntry(i, size)
			}
			got := c.received(t, keyframe.send(t, 1, batchFrame(kcpBatchMagic, entries...)))
			if !slices.EqualFunc(got, entries, bytes.Equal) {
				t.Fatalf("%d entries of %d bytes: %d came, or not as they were", count, size, len(got))
			}
		}
	}
}

// TestAKCPPacketGoesOutInOneRTPPacket: a frame with a single KCP packet is as
// long as they get, and still one packet to lose.
func TestAKCPPacketGoesOutInOneRTPPacket(t *testing.T) {
	c := aloneCarriers(t)[0]
	entry := kcpEntry(1, kcpMTU)
	packets := c.send(t, 1, frameOf(9, 8, 7, entry))
	if len(packets) != 1 {
		t.Fatalf("a KCP packet went out in %d packets", len(packets))
	}
	if got := c.received(t, packets); len(got) != 1 || !bytes.Equal(got[0], entry) {
		t.Fatal("it did not come as it was sent")
	}
	if packets := c.send(t, 1, batchFrame(kcpBatchMagic, entry, entry)); len(packets) != 2 {
		t.Fatalf("two KCP packets went out in %d packets: the first has no room for one", len(packets))
	}
}

// TestVP8PayloaderWritesPionsDescriptors compares the descriptors with those
// of the packetizer this one stands in for, over the three widths of a picture
// id and its wrap.
func TestVP8PayloaderWritesPionsDescriptors(t *testing.T) {
	ours, theirs := &vp8Payloader{}, &codecs.VP8Payloader{EnablePictureID: true}
	sample := frameOf(1, 2, 3, bytes.Repeat([]byte{0x5a}, 3000)) // no batch: cut the same way
	for id := range 0x8000 + 200 {
		got, want := ours.Payload(pionVideoMTU, sample), theirs.Payload(pionVideoMTU, sample)
		if !slices.EqualFunc(got, want, bytes.Equal) {
			t.Fatalf("sample %d: %d packets that start % x, want %d that start % x",
				id, len(got), got[0][:4], len(want), want[0][:4])
		}
		if id > 300 && id < 0x7ff0 {
			ours.pictureID++ // the long middle, one in two
			_ = theirs.Payload(pionVideoMTU, sample[:1])
		}
	}
	if got := ours.Payload(pionVideoMTU, nil); len(got) != 0 {
		t.Fatal("an empty sample makes no packet")
	}
	if got := ours.Payload(vp8DescriptorMax, sample); len(got) != 0 {
		t.Fatal("an MTU the descriptor does not fit makes no packet")
	}
}
