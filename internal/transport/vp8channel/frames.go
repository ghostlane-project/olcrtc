package vp8channel

// ai-generated: the whole file (issue #12: the frame size a data lane keeps
// on a path that loses packets).

import (
	"cmp"
	"encoding/binary"
	"sync"

	kcp "github.com/xtaci/kcp-go/v5"
)

const (
	// deliveryBucketMs is how many milliseconds of KCP timestamps one bucket
	// of the delivery count spans.
	deliveryBucketMs = 250
	// minJudgedPushes is the fewest pushed packets a judgement rests on,
	// and minJudgedFrames the fewest frames they came in: where a frame
	// arrives whole or not at all its packets share one fate, and it is the
	// frames that make the evidence. Sixty-four packets is a frame and a
	// half at full size, and a lane on a path losing one packet in a hundred
	// read shares of 0.01 and 0.14 off such samples and shrank frames it had
	// no reason to.
	minJudgedPushes = 64
	minJudgedFrames = 24
	// minFramePackets is the fewest KCP packets a dark spell or a cut leaves
	// a frame. Smaller ones carry less than they save on any path that lets
	// three packets in four through, and a window of repeats does not fit
	// into frames of one: a transfer that lost its first full frames, one
	// packet in sixteen on a path that repairs nothing, stood still for half
	// a minute in them.
	minFramePackets = 4

	// A peer that puts every frame together and reads them in order holds
	// what follows a lost packet until its repair is in, and only so much of
	// it: 256 packets in this package (reorderWindow), and the clients before
	// this rule took no repair more than 100 packets behind the newest. At
	// sixty full frames a second that is 80 ms and 30, less than a repair
	// takes, so the frame is given up, and KCP resends its packets into the
	// next full frame. Such a peer keeps up with so many packets and no more,
	// as a policer lets so many through: over that number the answered share
	// falls as the frames grow, what comes back of a frame stays what it was,
	// and the transfer slows long before that, because KCP waits for the few
	// packets that were lost over and over. On a path that loses three packets
	// in a hundred, twice, with a round trip of 100 ms, frames of 16 packets
	// carried 5.8 to 6.4 Mbit/s and full ones 0.7 to 1.9, with the share at
	// 0.95 and at 0.4.
	//
	// So two judgements in a row under lossyShare cut the frames to what came
	// back of them, firstCut of it where they were full: of full frames more
	// comes back than the peer keeps up with, half of it twice. A capped lane
	// is held tighter, to cappedShare, since past the edge a packet more costs
	// more than it carries.
	lossyShare  = 0.75
	cappedShare = 0.9
	firstCut    = 0.8
	// A path that loses the same share whatever the frames are is not helped
	// by smaller ones: a peer that reads every packet of a frame by itself,
	// on a relay that repairs nothing, answers 0.83 at five packets lost in a
	// hundred, and a lane that kept cutting for it went from 14.7 Mbit/s to
	// 1.3. So a cut is on trial: unless it brings back cutGain of what was
	// missing it is taken back, and what the smaller frames read is what the
	// shares are measured by for the next flatBuckets. Where next to nothing
	// got through, twice as much is enough: a line of half a megabit answers
	// two in a hundred of full frames and a fifth of the smallest, and the
	// frames went back to full for it, thirty times what it carries.
	cutGain     = 1.0 / 3
	flatBuckets = 120
	// A capped lane whose cap holds data back raises it by a quarter after
	// raiseBuckets, and that is on trial as well: one lossy judgement takes it
	// back, and the next raise waits twice as long, up to maxRaiseBuckets.
	raiseBuckets    = 4
	maxRaiseBuckets = 64
	// Losses come in bursts, a phone between two cells, and leave a path as
	// good as it was. Frames of a size that read cleanShare until the losses
	// came go back to it with the first judgement that reads so again, once:
	// if the losses are still there it takes the raises.
	cleanShare = 0.95

	// kcpTSOff is where the timestamp sits in a KCP segment header.
	kcpTSOff = 8
)

// stampClock turns kcp-go's timestamps, uint32 milliseconds that wrap every
// 49.7 days, into a count that keeps rising: each stamp is read as the signed
// difference from the newest one seen. Without it the bucket ids of a session
// alive at the wrap fall behind the newest one acknowledged, every bucket
// after it is judged before its acknowledgements are in, and the lane caps
// its frames on a path that loses nothing.
//
// Only what this end pushed moves it. The stamps that come back are what their
// sender wrote there.
type stampClock struct {
	newest int64
	seen   bool
}

// at is ts on the rising count.
func (c *stampClock) at(ts uint32) int64 {
	if !c.seen {
		return int64(ts)
	}
	return c.newest + int64(int32(ts-uint32(c.newest))) //nolint:gosec // the signed difference is the point
}

// pushed moves the count on to ts, the stamp of a push.
func (c *stampClock) pushed(ts uint32) {
	c.newest, c.seen = max(c.newest, c.at(ts)), true
}

// deliveryTrack counts the packets with a push a conn sends and the packets
// of acknowledgements that come back for them, both under the timestamp of
// the packet's last push: an acknowledgement echoes it. A conn acknowledges
// every packet it receives on its own (SetACKNoDelay), always including the
// packet's last push, so the second count over the first is the share of
// packets that got through and back. Pushes go out in timestamp order and
// acknowledgements come back nearly so: a frame that waits for the repair of
// a packet is answered after the ones that passed it (reorderBuffer), by as
// much as a gap is held open. So once an acknowledgement is back for the
// bucket after the next, a bucket has all it is going to get, whatever the
// round trip.
type deliveryTrack struct {
	mu        sync.Mutex
	clock     stampClock
	buckets   [32]deliveryBucket
	newestAck int64 // the bucket of the newest push acknowledged, zero for none
}

// deliveryBucket is one bucket of the count; id is the unwrapped timestamp
// over deliveryBucketMs plus one, zero for an unused bucket.
type deliveryBucket struct {
	id int64
	delivery
}

// delivery is what became of the packets of some frames: the packets with a
// push that went out, the packets of acknowledgements that came back for them,
// and the frames they went out in. sizes is the sum of every push's own frame
// size, so sizes over pushes is the frame the average packet went out in: the
// many small frames between the pages of a browser say nothing of how the big
// ones fare.
type delivery struct {
	pushes, acks, frames, sizes int
}

// add adds what became of other frames.
func (d *delivery) add(o delivery) {
	d.pushes += o.pushes
	d.acks += o.acks
	d.frames += o.frames
	d.sizes += o.sizes
}

// share is the share of the pushed packets that got through and back.
func (d *delivery) share() float64 { return float64(d.acks) / float64(d.pushes) }

// fills reports whether d is enough for so many judgements.
func (d *delivery) fills(judgements int) bool {
	return d.pushes >= judgements*minJudgedPushes && d.frames >= judgements*minJudgedFrames
}

// frame is how many packets the frame of the average packet held.
func (d *delivery) frame() float64 { return float64(d.sizes) / float64(d.pushes) }

// count adds d under the push timestamp ts and returns its bucket. An
// acknowledgement for a time nothing was pushed at yet, or for a bucket
// already judged or reused, is dropped.
func (t *deliveryTrack) count(ts uint32, d delivery) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if d.pushes > 0 {
		t.clock.pushed(ts)
	}
	at := t.clock.at(ts)
	id := at/deliveryBucketMs + 1
	if !t.clock.seen || at < 0 || at > t.clock.newest {
		return id
	}
	if d.acks > 0 {
		t.newestAck = max(t.newestAck, id)
	}
	b := &t.buckets[id%int64(len(t.buckets))]
	if b.id != id {
		if d.pushes == 0 || id < b.id {
			return id
		}
		*b = deliveryBucket{id: id}
	}
	b.add(d)
	return id
}

// take clears the buckets that have all they are going to get, those from
// before the one in front of the newest acknowledged, and returns what those
// from the bucket id from on hold.
func (t *deliveryTrack) take(from int64) delivery {
	t.mu.Lock()
	defer t.mu.Unlock()
	var d delivery
	if t.newestAck == 0 {
		return d
	}
	for i := range t.buckets {
		b := &t.buckets[i]
		if b.id == 0 || b.id >= t.newestAck-1 {
			continue
		}
		if b.id >= from {
			d.add(b.delivery)
		}
		*b = deliveryBucket{}
	}
	return d
}

// frameCap is the most KCP packets a data lane puts in one frame: what the
// path and the peer keep up with, where that is less than a full frame.
type frameCap struct {
	// limit is the cap, zero for none, in force since the bucket changedAt.
	// newest is the newest bucket a push went out in, and since the first one
	// whose pushes all went out under the current limit. seen is the evidence
	// gathered from there.
	limit         int
	newest, since int64
	changedAt     int64
	seen          delivery
	// held is whether the cap left data queued since it last changed: one
	// that did not is not raised, so a lane that went quiet does not start its
	// next transfer over the edge.
	held bool
	// lossy is what the last judgement of this size saw if it read as lossy,
	// and clean whether any has read clean. One lossy reading is a run of bad
	// luck as often as it is a lossy path.
	lossy delivery
	clean bool
	// triedFrom is the size a change on trial was made from, more than the
	// cap for a cut and less for a raise, zero with none on trial. cutShare is
	// the share a cut was made at, and wait what the next raise waits, zero
	// for raiseBuckets.
	triedFrom int
	cutShare  float64
	wait      int64
	// home is the size that read clean until the losses came, zero for none.
	home int
	// flat is the share smaller frames read when they did not help, or the
	// smallest ones, what the path answers whatever their size, taken for that
	// until flatUntil.
	flat      float64
	flatUntil int64
}

// pushed counts a packet with a push that went out under timestamp ts.
func (f *frameCap) pushed(track *deliveryTrack, ts uint32) {
	f.newest = max(f.newest, track.count(ts, delivery{pushes: 1}))
}

// wrote counts the frame packets pushes went out in, under the timestamp of
// its last one.
func (f *frameCap) wrote(track *deliveryTrack, ts uint32, packets int) {
	track.count(ts, delivery{frames: 1, sizes: packets * packets})
}

// forget drops the evidence gathered so far, and what was pushed before now:
// the lane came back from a dark spell, which says nothing of how lossy the
// path is. A change on trial stands.
func (f *frameCap) forget() {
	f.seen, f.lossy, f.since, f.triedFrom = delivery{}, delivery{}, f.newest+1, 0
}

// halve halves the cap, down to minFramePackets, as the lane goes dark, and
// reports whether it changed. Where next to no full frame gets through the
// lane goes dark before a share could be weighed, and halving is what lets one
// be. A relay that stopped forwarding for being over its budget takes smaller
// frames just as well, and the cap grows back from there, a quarter at a time,
// once they come back clean: what read clean before the spell says nothing now.
func (f *frameCap) halve(full int) bool {
	before := f.limit
	f.set(max(cmp.Or(before, full)/2, minFramePackets), full)
	f.home, f.wait = 0, 0
	f.forget()
	return f.limit != before
}

// set puts a cap in force, none at full or over it.
func (f *frameCap) set(limit, full int) {
	if limit >= full {
		limit = 0
	}
	f.limit, f.since, f.changedAt = limit, f.newest+1, f.newest
	f.held, f.lossy, f.clean, f.triedFrom = false, delivery{}, false, 0
}

// judge weighs what came back of the packets whose answers are all in
// (deliveryTrack) and changes the cap when there is enough of it. full is how
// many packets a sample holds. It returns the share judged and whether the cap
// changed.
func (f *frameCap) judge(track *deliveryTrack, full int) (float64, bool) {
	f.seen.add(track.take(f.since))
	size, need := cmp.Or(f.limit, full), 1
	if f.triedFrom > size {
		need = 2
	}
	if !f.seen.fills(need) {
		return 0, false
	}
	if f.triedFrom > size && !f.helps(f.seen.share()) && !f.seen.fills(2*need) {
		return 0, false // it decides over a cut for the next half a minute
	}
	d, before := f.seen, f.limit
	f.seen = delivery{}
	if d.acks == 0 {
		// A relay that stopped forwarding for a while, and no loss: the lane's
		// dark spells deal with that.
		f.lossy = delivery{}
		return 0, false
	}
	f.weigh(&d, size, full)
	return d.share(), f.limit != before
}

// weigh decides over the cap by what became of frames of up to size packets.
func (f *frameCap) weigh(d *delivery, size, full int) {
	line, best := cappedShare, f.best()
	if f.limit == 0 {
		line = lossyShare
	}
	// A cap is for the big frames: the losses of small ones it would leave as
	// they are.
	share, big := d.share(), 2*d.frame() >= float64(size)
	clean, from, before := share >= cleanShare*best, f.triedFrom, f.lossy
	f.triedFrom, f.lossy = 0, delivery{}
	lossy, raised := big && share < line*best, from > 0 && from < size
	switch {
	case from > size && !f.helps(share):
		f.set(from, full)
		f.home, f.flat, f.flatUntil = 0, share, f.newest+flatBuckets
	case lossy && raised:
		f.set(from, full)
		f.wait = min(2*max(f.wait, raiseBuckets), maxRaiseBuckets)
	case lossy:
		f.weighLosses(d, before, size, full)
	case share >= cleanShare && f.home > size:
		f.set(f.home, full)
		f.home = 0
	default:
		f.clean = f.clean || big && clean
		f.raise(size, full, raised)
	}
}

// weighLosses cuts the frames, of up to size packets now, once the judgement
// before this one was lossy as well. The smallest frames are not cut: what the
// path answers of them it answers of any, and the raises are measured by that.
func (f *frameCap) weighLosses(d *delivery, before delivery, size, full int) {
	f.lossy = *d
	if before.pushes == 0 {
		return
	}
	d.add(before)
	if size > minFramePackets {
		f.cut(d, size, full)
	} else {
		f.lossy, f.flat, f.flatUntil = delivery{}, d.share(), f.newest+flatBuckets
	}
}

// helps reports whether a share is worth the cut on trial.
func (f *frameCap) helps(share float64) bool {
	return share >= min(f.cutShare+(1-f.cutShare)*cutGain, 2*f.cutShare)
}

// best is the share the path can be expected to bring back.
func (f *frameCap) best() float64 {
	if f.newest < f.flatUntil {
		return f.flat
	}
	return 1
}

// raise lets the frames, of up to size packets now, grow by a quarter if the
// cap has held data back for long enough. worked says that the raise before
// has just come through its trial.
func (f *frameCap) raise(size, full int, worked bool) {
	if worked {
		f.wait = 0
	}
	if f.held && f.newest-f.changedAt >= max(f.wait, raiseBuckets) {
		f.set(size+max(size/4, 1), full)
		f.triedFrom = size
	}
}

// cut caps the frames, of up to size packets now, at what came back of them.
func (f *frameCap) cut(d *delivery, size, full int) {
	back := d.share() * d.frame()
	if f.limit == 0 {
		back *= firstCut
	}
	if f.clean {
		f.home = size
	}
	f.set(min(max(int(back), minFramePackets), size-1), full)
	f.triedFrom, f.cutShare, f.wait = size, d.share(), 0
}

// packetStamp is what stampsOf reads off a KCP packet: the timestamps of its
// last push and of its last acknowledgement, the push's number, and whether it
// has either.
type packetStamp struct {
	push, pushSN, ack uint32
	pushed, acked     bool
}

// stampsOf walks a KCP packet for its packetStamp. kcp-go packs
// acknowledgements first and a packet of them alone is walked to its end; a
// length longer than what is left ends the walk.
func stampsOf(segs []byte) packetStamp {
	var st packetStamp
	for len(segs) >= kcp.IKCP_OVERHEAD {
		ts := binary.LittleEndian.Uint32(segs[kcpTSOff:])
		switch segs[kcpCmdOff] {
		case kcp.IKCP_CMD_PUSH:
			st.push, st.pushSN, st.pushed = ts, binary.LittleEndian.Uint32(segs[kcpSNOff:]), true
		case kcp.IKCP_CMD_ACK:
			st.ack, st.acked = ts, true
		}
		size := binary.LittleEndian.Uint32(segs[kcpLenOff:])
		rest := segs[kcp.IKCP_OVERHEAD:]
		if uint64(size) > uint64(len(rest)) {
			break
		}
		segs = rest[size:]
	}
	return st
}
