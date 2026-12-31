package vp8channel

// ai-generated: the whole file (issue #12: a lane that keeps no more under way
// than the line in front of its peer takes without a queue of its own).

import (
	"cmp"
	"time"
)

const (
	// A lane whose peer is on a slower line, a phone's mobile network as often
	// as not, has what it keeps under way stand in that line's queue. 1024
	// segments are a second of a line of 10 Mbit/s: a second in front of every
	// page opened next to a download, and long enough for KCP's timers to take
	// what stands there for lost and send it again, a third of all that went
	// out in a laboratory room. A window that fits such a line, on the other
	// hand, is a third of what a path of 300 ms has under way.
	//
	// So the window follows the round trip, and only while it is what holds
	// the lane back. A round trip that stays lineQueued over the shortest one
	// seen is a queue, and the window becomes what brings it to lineAim. Up to
	// there it grows: it doubles while the round trip stays within lineClear
	// and has never met a queue, and goes on by a quarter once it has, by an
	// eighth beyond lineClear and while it is under twice minCapWindow. More
	// than that at a time would put a slow line's round trip past KCP's timers
	// in one step.
	//
	// A round trip that is still that long after cuts that took half of the
	// window, and did not get shorter by half of what they should have
	// brought, is no queue of the lane's: the path is longer than it was, a
	// phone in another cell. It becomes the shortest one, and the window is
	// what it was before the cuts. Without that a path that goes from 40 ms to
	// 200 is left with a window for a tenth of its rate, for good. Smaller
	// cuts say little: a line that drops what its queue has no room for keeps
	// the round trip of a full queue until the window fits. And no cut goes
	// under minCapWindow, so there the round trip is taken for the path's as it
	// is: a phone that comes from a line of 1 Mbit/s to a fast one 150 ms
	// longer would stay at that window for the rest of the session. A line that
	// is as slow as that has a little more of a queue for it.
	lineQueued = 120 * time.Millisecond
	lineAim    = 80 * time.Millisecond
	lineClear  = 60 * time.Millisecond
	// lineStart is the window of a session that knows nothing of its line.
	lineStart = 256
	// A window is judged once it has held the lane back for a round trip as
	// long as the one measured just then, and lineSettle after that: until
	// then the round trip is that of the window before it. A peer that reads
	// its packets strictly in order answers nothing behind a lost one for half
	// a second, and then everything at once: the round trip jumps, it is the
	// wait's and not the line's, and the wait here begins again. lineLook is
	// how long the round trip must not once come near the shortest one to be a
	// queue: one that waits for the repair of lost packets does.
	lineSettle = 100 * time.Millisecond
	lineLook   = 250 * time.Millisecond
)

// lineWindow is how many segments a data lane may have under way for the line
// in front of its peer.
type lineWindow struct {
	// slack is how much longer a round trip gets in the relay itself under
	// load: a queue is what comes on top of it.
	slack time.Duration
	// limit is the window, zero before the first change. queued says it has
	// met a queue.
	limit  int
	queued bool
	// heldAt is since when the window is what holds the lane back, zero while
	// it is not, and since when that has lasted for a round trip.
	heldAt, since int64
	// least is the shortest round trip seen, low the shortest since the
	// window settled, zero until it has.
	least, low time.Duration
	// before is the window in front of the last cuts in a row, zero without
	// one, and cutAt the round trip they began at.
	before int
	cutAt  time.Duration
}

// window is the window where the peer takes most.
func (w *lineWindow) window(most int) int {
	return min(cmp.Or(w.limit, lineStart), most)
}

// judge weighs the round trip KCP measures against the shortest one, with
// underway segments not answered yet, and reports whether the window changed.
func (w *lineWindow) judge(now int64, trip time.Duration, underway, most int) bool {
	if trip <= 0 {
		return false
	}
	w.least = min(cmp.Or(w.least, trip), trip)
	limit := w.window(most)
	if 4*underway < 3*limit || underway > limit {
		// What holds the lane back is not the window, or still the one before
		// a cut.
		w.heldAt = 0
		return false
	}
	w.heldAt = cmp.Or(w.heldAt, now)
	if time.Duration(now-w.heldAt) < trip {
		w.since, w.low = now, 0
		return false
	}
	settled := time.Duration(now-w.since) - lineSettle
	if settled < 0 {
		return false
	}
	w.low = min(cmp.Or(w.low, trip), trip)
	if w.low >= w.least+w.slack+lineClear && settled < lineLook {
		return false
	}
	w.heldAt = 0
	w.limit = min(w.next(limit, underway), most)
	return w.limit != limit
}

// next is the window after one of limit segments with underway not answered.
func (w *lineWindow) next(limit, underway int) int {
	over, aim := w.low-w.least-w.slack, w.least+w.slack+lineAim
	if over <= lineQueued {
		w.before = 0
		switch {
		case over >= lineClear, w.queued && limit < 2*minCapWindow:
			w.queued = true
			return limit + limit/8
		case w.queued:
			return limit + limit/4
		default:
			return 2 * limit
		}
	}
	w.queued = true
	if w.before == 0 {
		w.before, w.cutAt = limit, w.low
	} else if w.pathIsLonger(limit, aim) {
		limit, w.least, w.before = w.before, w.low, 0
		return limit
	}
	if limit <= minCapWindow {
		w.least, w.before = w.low, 0
		return limit + limit/8
	}
	return max(int(int64(underway)*int64(aim)/int64(w.low)), minCapWindow)
}

// pathIsLonger reports whether the last cuts, down to limit, say that what
// keeps the round trip over aim is not the lane's own queue.
func (w *lineWindow) pathIsLonger(limit int, aim time.Duration) bool {
	made := max(w.cutAt*time.Duration(limit)/time.Duration(w.before), aim)
	return limit <= max(w.before/2, minCapWindow) && w.low > (w.cutAt+made)/2
}
