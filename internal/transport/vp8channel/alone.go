package vp8channel

// ai-generated: the whole file.

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// A frame goes out in some fifty RTP packets, and to its receiver it was all
// of them or nothing: with one packet in a hundred lost, four frames in ten
// were broken, and with three in a hundred four in five. But what a frame
// carries are whole KCP packets, each with a checksum of its own, and none of
// them needs the others. So a batch is cut between its entries, and every RTP
// packet after the first opens with the frame's address, which the first has
// in the epoch header: each can be read whatever became of the rest, and a
// lost one costs the KCP packet that was in it.
//
// A receiver that knows only whole frames notices nothing. The packets put
// together are the same batch with the address in it once per cut: an entry
// too short for a KCP segment, and no datagram either, which KCP and the
// datagram lane pass over.

const (
	// addressLen is token, src and dst with their CRC, as the epoch header
	// has them.
	addressLen = epochHdrLen - tokenOff
	// addressEntryLen is the address as an entry of a batch: its length in
	// front and, behind it, the CRC-32C that ends every packet of KCP's.
	addressEntryLen = batchLenLen + addressLen + wireCRCLen
)

func appendAddressEntry(dst, address []byte) []byte {
	dst = binary.BigEndian.AppendUint16(dst, addressLen+wireCRCLen)
	dst = append(dst, address...)
	return binary.BigEndian.AppendUint32(dst, crc32.Checksum(address, crcTable))
}

// batchEntries is what follows the magic of a batch, of KCP packets or of
// datagrams.
func batchEntries(payload []byte) ([]byte, bool) {
	if bytes.HasPrefix(payload, kcpBatchMagic[:]) || bytes.HasPrefix(payload, datagramBatchMagic[:]) {
		return payload[len(kcpBatchMagic):], true
	}
	return nil, false
}

// entryLen is the length of the first entry with the prefix that says it, 0
// where no whole entry is.
func entryLen(entries []byte) int {
	if len(entries) < batchLenLen {
		return 0
	}
	size := batchLenLen + int(binary.BigEndian.Uint16(entries))
	if size == batchLenLen || size > len(entries) {
		return 0
	}
	return size
}

// shares says where each RTP packet's share of a sample ends, with first bytes
// of it at most in the first packet and rest in the others, and whether they
// are cut so that each can be read alone. batch and end say where the batch in
// the sample starts and ends; what is behind it goes with its last entry. A
// sample that is no batch, or has an entry no packet holds, is cut where a
// packet is full, and is read whole.
func shares(sample []byte, batch, end, first, rest int) ([]int, bool) {
	if ends := sharesOfBatch(sample, batch, end, first, rest-addressEntryLen); ends != nil {
		return ends, true
	}
	var ends []int
	for at := min(first, len(sample)); ; at = min(at+rest, len(sample)) {
		ends = append(ends, at)
		if at == len(sample) {
			return ends, false
		}
	}
}

func sharesOfBatch(sample []byte, batch, end, first, rest int) []int {
	entries, ok := batchEntries(sample[batch:end])
	if !ok {
		return nil
	}
	behind := len(sample) - end
	first, rest = first-behind, rest-behind
	if end-len(entries) > first {
		return nil // a keyframe is padded in front of its batch
	}
	var ends []int
	start, room := 0, first
	for at := end - len(entries); at < end; {
		size := entryLen(sample[at:end])
		if size == 0 {
			return nil
		}
		if at+size-start > room {
			ends = append(ends, at)
			start, room = at, rest
		}
		if size > room {
			return nil
		}
		at += size
	}
	return append(ends, len(sample))
}

// readAlone reads an RTP packet's share of a frame that opens with the frame's
// address: a frame of its own in the transport's layout, built in dst. It is
// nil for a share of a frame that has to be put together.
func readAlone(dst, share []byte) []byte {
	if !readsAlone(share) {
		return nil
	}
	entries := share[addressEntryLen:]
	magic := kcpBatchMagic
	if _, ok := splitDatagramPayload(entries[batchLenLen:]); ok {
		magic = datagramBatchMagic
	}
	dst = append(dst[:0], vp8Keepalive...)
	dst = append(dst, share[batchLenLen:batchLenLen+addressLen]...)
	dst = append(dst, magic[:]...)
	return append(dst, entries...)
}

// readsAlone reports whether a share opens with the frame's address and holds
// whole entries behind it and nothing else. The address alone does not say so:
// a relay may put frames together and cut them anew, as VK Teams' does, and
// where one of its cuts falls on one of ours a packet opens with the address
// and ends inside an entry.
func readsAlone(share []byte) bool {
	return opensWithAddress(share) && wholeEntries(share[addressEntryLen:])
}

func opensWithAddress(share []byte) bool {
	if len(share) < addressEntryLen || binary.BigEndian.Uint16(share) != addressLen+wireCRCLen {
		return false
	}
	address := share[batchLenLen : batchLenLen+addressLen]
	return crc32.ChecksumIEEE(address[:addressLen-4]) == binary.BigEndian.Uint32(address[addressLen-4:])
}

// readFirst reads the first share of a frame, in the transport's layout: the
// share itself where it holds whole entries and nothing else, and whether the
// frame has to be put together. With whole entries it is handed on before the
// rest. A sender that cuts where a packet is full gets there once in a while
// too, and those entries come again with the frame: KCP drops a segment it
// has, and a datagram may come twice. A share that ends where the entries
// begin has none: the first of them found no room in it.
func readFirst(share []byte) ([]byte, bool) {
	if len(share) < epochHdrLen {
		return nil, true
	}
	entries, ok := batchEntries(share[epochHdrLen:])
	switch {
	case !ok:
		return nil, true
	case wholeEntries(entries):
		return share, false
	default:
		return nil, len(entries) > 0
	}
}

// wholeEntries reports whether entries are one or more of a batch's and
// nothing else.
func wholeEntries(entries []byte) bool {
	if len(entries) == 0 {
		return false
	}
	for len(entries) > 0 {
		size := entryLen(entries)
		if size == 0 {
			return false
		}
		entries = entries[size:]
	}
	return true
}
