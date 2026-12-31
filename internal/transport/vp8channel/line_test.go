package vp8channel

import (
	"cmp"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// someLine is a path of a base round trip whose last part carries rate Mbit/s.
type someLine struct {
	base time.Duration
	rate int64
}

// lineRun is a session over such lines, with a lane that writes 28 Mbit/s for
// as long as its window lets it and a line that keeps whatever it is given.
type lineRun struct {
	w         lineWindow
	now, free int64 // free is when the line has sent all it holds
	trip      time.Duration
	pushes    []linePush // what is under way
	answered  int
	windows   []int // what the window went through
}

type linePush struct{ sentAt, answeredAt int64 }

const lineRunMost = 1024

// drive has the lane write to the line for a while, sixty ticks a second, and
// returns how many Mbit/s came through and the longest round trip.
func (r *lineRun) drive(line someLine, long time.Duration) (float64, time.Duration) {
	var longest time.Duration
	each := kcpMTU * 8 * 1000 / line.rate // the time a segment takes in the line
	before := r.answered
	for end := r.now + int64(long); r.now < end; {
		r.now += int64(time.Second) / 60
		for len(r.pushes) > 0 && r.pushes[0].answeredAt <= r.now {
			rtt := time.Duration(r.now - r.pushes[0].sentAt)
			r.trip = cmp.Or(r.trip, rtt)
			r.trip += (rtt - r.trip) / 8
			r.pushes = r.pushes[1:]
			r.answered++
		}
		for range min(r.w.window(lineRunMost)-len(r.pushes), 53) {
			r.free = max(r.free, r.now) + each
			r.pushes = append(r.pushes, linePush{r.now, r.free + int64(line.base)})
		}
		if r.w.judge(r.now, r.trip, len(r.pushes), lineRunMost) {
			r.windows = append(r.windows, r.w.window(lineRunMost))
		}
		longest = max(longest, r.trip)
	}
	return float64((r.answered-before)*kcpMTU*8) / long.Seconds() / 1e6, longest
}

// TestLineWindowKeepsNoQueueInASlowLine: what a lane has under way beyond what
// the line of its peer carries stands in that line's queue, in front of every
// page opened next to a download. A path that is long or fast has all of it.
func TestLineWindowKeepsNoQueueInASlowLine(t *testing.T) {
	const near, far = 113 * time.Millisecond, 330 * time.Millisecond
	for _, c := range []struct {
		name string
		line someLine
		want []int // the first five windows
	}{
		{"2 Mbit/s", someLine{near, 2}, []int{46, 51, 57, 47}},
		{"5 Mbit/s", someLine{near, 5}, []int{108, 121, 136, 109, 122}},
		{"10 Mbit/s", someLine{near, 10}, []int{288, 220, 247, 277, 217}},
		{"15 Mbit/s", someLine{near, 15}, []int{512, 369, 415, 326, 366}},
		{"20 Mbit/s", someLine{near, 20}, []int{512, 576, 446, 501, 563}},
		{"100 Mbit/s", someLine{near, 100}, []int{512, 1024}},
		{"5 Mbit/s far away", someLine{far, 5}, []int{228, 256, 228, 256, 228}},
		{"10 Mbit/s far away", someLine{far, 10}, []int{512, 457, 514, 455, 511}},
		{"100 Mbit/s far away", someLine{far, 100}, []int{512, 1024}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var r lineRun
			r.drive(c.line, 5*time.Second)
			if got := r.windows[:min(len(r.windows), 5)]; !slices.Equal(got, c.want) {
				t.Fatalf("the window went through %v, want %v", got, c.want)
			}
			came, longest := r.drive(c.line, 25*time.Second)
			if want := min(float64(c.line.rate), 28) * .97; came < want {
				t.Errorf("%.1f Mbit/s came through, want %.1f", came, want)
			}
			// At lineQueued over the shortest one it may grow by an eighth.
			if allowed := (c.line.base+lineQueued)*9/8 + time.Second/60; longest > allowed {
				t.Errorf("a round trip of %s over a path of %s, want at most %s", longest, c.line.base, allowed)
			}
		})
	}
}

// TestLineWindowTakesTheRelaysDelayForNoQueue: a relay that holds what it
// forwards under load, now and then for a moment not, looks like a line with a
// queue, and a fast path is left with a tenth of its rate. A window that knows
// of the delay grows all the same, and takes for a queue what comes on top of
// it.
func TestLineWindowTakesTheRelaysDelayForNoQueue(t *testing.T) {
	const near, relay, slack = 113 * time.Millisecond, 350 * time.Millisecond, 600 * time.Millisecond
	// The rate of the tenth of ten rounds.
	fast := func(slack time.Duration) float64 {
		r := lineRun{w: lineWindow{slack: slack}}
		var came float64
		for range 10 {
			held, _ := r.drive(someLine{near + relay, 100}, 1500*time.Millisecond)
			free, _ := r.drive(someLine{near, 100}, 500*time.Millisecond)
			came = (3*held + free) / 4
		}
		return came
	}
	if came := fast(0); came > 5 {
		t.Errorf("%.1f Mbit/s with the delay taken for a queue: the relay here is not like the one there is", came)
	}
	if came := fast(slack); came < 18 {
		t.Errorf("%.1f Mbit/s over a fast path", came)
	}
	r := lineRun{w: lineWindow{slack: slack}}
	r.drive(someLine{near + relay, 5}, 8*time.Second)
	came, longest := r.drive(someLine{near + relay, 5}, 16*time.Second)
	if allowed := (near+relay+slack+lineQueued)*9/8 + time.Second/60; came < 4.8 || longest > allowed {
		t.Errorf("%.1f Mbit/s over a line of 5, a round trip of %s, want at most %s", came, longest, allowed)
	}
}

// TestLineWindowFollowsItsPath: a phone comes from a slow network to a fast
// one, and from a near cell to a far one. The first is a round trip that gets
// shorter, and the window grows by no more than a quarter at a time. The
// second is one no cut makes shorter: it is not a queue.
func TestLineWindowFollowsItsPath(t *testing.T) {
	const ms = time.Millisecond
	for _, c := range []struct {
		name     string
		from, to someLine
		want     []int
	}{
		{
			"to a fast line", someLine{113 * ms, 5}, someLine{113 * ms, 100},
			[]int{136, 170, 212, 265, 331, 413, 516},
		},
		{
			"to a longer path", someLine{40 * ms, 100}, someLine{200 * ms, 100},
			[]int{512, 307, 184, 512, 640, 800, 1000},
		},
		{
			"from a narrow line to a longer path", someLine{113 * ms, 2}, someLine{273 * ms, 100},
			[]int{52, 39, 32, 52, 58, 65, 81, 101, 126, 157, 196, 245, 306, 382, 477, 596, 745, 931, 1024},
		},
		{
			"to a fast line on a longer path", someLine{113 * ms, 5}, someLine{273 * ms, 100},
			[]int{122, 84, 58, 122, 152, 190, 237, 296, 370, 462, 577, 721, 901, 1024},
		},
		{
			// The window was cut to minCapWindow for the first line, and nothing
			// of the second one's round trip is a queue.
			"from a very narrow line to a longer path", someLine{113 * ms, 1}, someLine{313 * ms, 100},
			[]int{36, 40, 45, 50, 56, 63, 70, 87, 108, 135, 168, 210, 262, 327, 408, 510, 637, 796, 995, 1024},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			var r lineRun
			r.drive(c.from, 5*time.Second)
			r.windows = nil
			r.drive(c.to, 15*time.Second)
			if !slices.Equal(r.windows, c.want) {
				t.Fatalf("the window went through %v, want %v", r.windows, c.want)
			}
		})
	}
}

// lineTrips has a window of lineStart segments on a path of 113 ms judged for
// two seconds, and returns when it first changes and to what.
func lineTrips(underway int, trip func(at time.Duration) time.Duration) (time.Duration, int) {
	w := lineWindow{queued: true, least: 113 * time.Millisecond}
	for tick := range int64(2 * 60) {
		at := time.Duration(tick) * time.Second / 60
		if w.judge(int64(time.Hour+at), trip(at), underway, lineRunMost) {
			return at, w.limit
		}
	}
	return 0, lineStart
}

// TestLineWindowWaitsForAnswers: until what a window has put under way is
// answered the round trip is that of the window before it.
func TestLineWindowWaitsForAnswers(t *testing.T) {
	const trip = 600 * time.Millisecond
	at, limit := lineTrips(200, func(time.Duration) time.Duration { return trip })
	if want := 64; limit != want { // what 193 ms of the 600 had room for
		t.Fatalf("a window of %d segments, want %d", limit, want)
	}
	if want := trip + lineSettle + lineLook; (at - want).Abs() > time.Second/30 {
		t.Fatalf("judged after %s, want %s", at, want)
	}
}

// TestLineWindowWaitsOutAStall: a peer that reads its packets strictly in order
// answers nothing behind a lost one, and once that has come it answers
// everything at once. The round trip says how long that took. It says what the
// line does again only with the answers after those.
func TestLineWindowWaitsOutAStall(t *testing.T) {
	at, limit := lineTrips(lineStart, func(at time.Duration) time.Duration {
		switch {
		case at < 500*time.Millisecond:
			return 300 * time.Millisecond
		case at < 700*time.Millisecond:
			return 900 * time.Millisecond
		default:
			return 130 * time.Millisecond
		}
	})
	if want := lineStart + lineStart/4; limit != want {
		t.Fatalf("a window of %d segments after %s, want %d", limit, at, want)
	}
}

// TestLineWindowJudgesACutByWhatWentOutUnderIt: a lane that has more under way
// than its window lets out is still emptying the line's queue. The round trips
// it measures are of pushes from before the cut.
func TestLineWindowJudgesACutByWhatWentOutUnderIt(t *testing.T) {
	w := lineWindow{limit: 64, queued: true, least: 113 * time.Millisecond}
	for tick := range int64(5 * 60) {
		underway := max(512-int(tick), 65)
		if w.judge((tick+1)*int64(time.Second)/60, time.Second, underway, lineRunMost) {
			t.Fatalf("a window of %d with %d pushes of the one before under way", w.window(lineRunMost), underway)
		}
	}
}

// TestLineWindowTellsAQueueFromALongerPath: half the window makes the round trip
// of a queue half as long. One that lost less than half of that is the path's.
func TestLineWindowTellsAQueueFromALongerPath(t *testing.T) {
	const ms = time.Millisecond
	for _, c := range []struct {
		limit  int
		low    time.Duration
		longer bool
	}{
		{256, 440 * ms, false}, {256, 460 * ms, true}, {257, 600 * ms, false},
		{100, 390 * ms, false}, {100, 400 * ms, true}, // no cut is asked for less than aim
	} {
		w := lineWindow{before: 512, cutAt: 600 * ms, low: c.low}
		if got := w.pathIsLonger(c.limit, 193*ms); got != c.longer {
			t.Errorf("%s at %d segments, after 600 ms at 512: a longer path %v, want %v", c.low, c.limit, got, c.longer)
		}
	}
}

// TestLineWindowTakesNoRepairForAQueue: on a path that loses packets the round
// trip is long every now and then, for as long as a lost packet takes to come
// again, and short in between.
func TestLineWindowTakesNoRepairForAQueue(t *testing.T) {
	const most = 1024
	var w lineWindow
	for tick := range int64(60 * 60) {
		trip := 110 * time.Millisecond
		if tick%15 > 2 {
			trip = 400 * time.Millisecond
		}
		before := w.window(most)
		if w.judge((tick+1)*int64(time.Second)/60, trip, before, most) && w.window(most) < before {
			t.Fatalf("the window went from %d to %d with nothing in the line's queue", before, w.window(most))
		}
	}
	if got := w.window(most); got != most {
		t.Fatalf("the window stayed at %d of %d", got, most)
	}
}

// TestLineWindowLearnsNothingFromAnIdleLane: KCP goes on naming the last round
// trip it measured, the one at the end of a download.
func TestLineWindowLearnsNothingFromAnIdleLane(t *testing.T) {
	var r lineRun
	r.drive(someLine{113 * time.Millisecond, 15}, 10*time.Second)
	before := r.w.window(lineRunMost)
	for range 60 * 60 {
		r.now += int64(time.Second) / 60
		if r.w.judge(r.now, time.Second, before/2, lineRunMost) {
			t.Fatalf("the window of a lane it did not hold back went from %d to %d", before, r.w.window(lineRunMost))
		}
	}
}

// TestADarkLanesWindowStands: while nothing is answered KCP goes on naming the
// round trip it measured last, with the window full. That is no line with room
// in it.
func TestADarkLanesWindowStands(t *testing.T) {
	tr := newStreamTransport(&fakeVideoStream{canSend: true}, nil,
		transport.Config{ChannelID: "dark-line"}, Options{FPS: 60, BatchSize: 64})
	conn := newKCPConn(make(chan *packetBuffer, 4), 8, testEpochHdr(1))
	conn.sent.Store(lineStart)
	lane := &dataLane{
		seen: conn, peerWindow: lineRunMost, name: "dark-line",
		trip: func() time.Duration { return 100 * time.Millisecond },
	}
	now := int64(time.Hour)
	grew := func(long time.Duration) bool {
		for end := now + int64(long); now < end; now += int64(time.Second) / 60 {
			if lane.followLine(tr, now) {
				return true
			}
		}
		return false
	}
	if grew(150 * time.Millisecond) {
		t.Fatal("the window was judged before a round trip and lineSettle were over")
	}
	lane.darkSince = now
	if grew(10 * time.Second) {
		t.Fatalf("a window of %d after a dark spell, want %d still", lane.line.limit, lineStart)
	}
	lane.darkSince = 0
	if grew(150 * time.Millisecond) {
		t.Fatal("the window was judged by the round trips of before the spell")
	}
	if !grew(time.Second) {
		t.Fatal("the window stood still after the spell")
	}
}

// TestALanesWindowFollowsItsLine: the lane counts what its session has under
// way and asks KCP for what the rule says, no more than the peer has room for;
// a new session starts over.
func TestALanesWindowFollowsItsLine(t *testing.T) {
	tr := newStreamTransport(&fakeVideoStream{canSend: true}, nil,
		transport.Config{ChannelID: "slow-line"}, Options{FPS: 60, BatchSize: 64})
	var (
		conn    *kcpConn
		windows []int
		trip    = 100 * time.Millisecond
	)
	lane := &dataLane{
		out: make(chan *packetBuffer, 512), conn: func() *kcpConn { return conn }, name: "slow-line",
		window: func(segments int) { windows = append(windows, segments) },
		trip:   func() time.Duration { return trip },
	}
	tick := func() { lane.flush(tr, func([]byte) bool { return true }) }
	for range 2 {
		lane.line.limit = 40 // the line of the session before
		conn = newKCPConn(lane.out, 8, testEpochHdr(1))
		nameWindow(conn, 512)
		tick()
	}
	window := func(from uint32) {
		for sn := from; sn < from+lineStart; sn++ {
			push := kcpSegmentAt(kcp.IKCP_CMD_PUSH, 1, "bulk")
			binary.LittleEndian.PutUint32(push[kcpSNOff:], sn)
			if _, err := conn.WriteTo(push, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	underway := func(want int) {
		t.Helper()
		if got := conn.underway(); got != want {
			t.Fatalf("%d pushes under way, want %d", got, want)
		}
	}
	window(0)
	underway(lineStart)
	tick()
	window(lineStart)
	underway(2 * lineStart)
	answer := kcpSegmentAt(kcp.IKCP_CMD_ACK, 1, "")
	binary.LittleEndian.PutUint32(answer[kcpUNAOff:], lineStart)
	conn.notePeer(answer)
	underway(lineStart)
	trip = time.Second
	lane.line.heldAt -= int64(trip) // it has stood in the line for long
	lane.line.since -= int64(lineSettle + lineLook)
	tick()
	if want := []int{lineStart, lineStart, 46}; !slices.Equal(windows, want) {
		t.Fatalf("the lane asked KCP for windows of %v segments, want %v", windows, want)
	}
}
