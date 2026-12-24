package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// watch services the end's rejoins until the test ends.
func (e *end) watch() {
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	go e.WatchConnection(ctx)
}

// within fails unless ok turns true inside d.
func within(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s within %s", what, d)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

//nolint:paralleltest // takes the process log
func TestEachEndOfTheCallRejoins(t *testing.T) {
	rows := []struct {
		reason string
		act    func(c *fakeConn)
		setUp  func(f *fakeSFU, e *end)
	}{
		{"socket closed", (*fakeConn).closeSocket, nil},
		{"leave", func(c *fakeConn) { c.sendLeave("SERVER_SHUTDOWN") }, nil},
		{"signal silent", (*fakeConn).goSilent, func(f *fakeSFU, _ *end) {
			f.timing(5, 1)
			f.chatter()
		}},
		{"ice failed", (*fakeConn).failICE, func(_ *fakeSFU, e *end) {
			e.tune = func(s *webrtc.SettingEngine) {
				loopback(s)
				s.SetICETimeouts(500*time.Millisecond, time.Second, 100*time.Millisecond)
			}
		}},
		{"peer closed", (*fakeConn).closePeers, nil},
	}
	out := captureLog(t)
	for _, row := range rows {
		f := newFakeSFU(t)
		e := newEnd(t, f, hostIdentity, "a")
		if row.setUp != nil {
			row.setUp(f, e)
		}
		e.connect()
		eventually(t, "the channels", func() bool { return f.subscribed(hostIdentity) })
		e.watch()
		row.act(f.live(hostIdentity))
		within(t, 3*time.Second, "a second join after "+row.reason, func() bool { return f.joined(hostIdentity) >= 2 })
		if !strings.Contains(out.String(), "bitrix24: rejoining: "+row.reason+"\n") {
			t.Fatalf("no %q in the log:\n%s", row.reason, out.String())
		}
		_ = e.Close()
	}
}

func TestPongsKeepASilentRoomAlive(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	f.timing(1, 2)
	e := join(t, f, hostIdentity)
	e.watch()
	time.Sleep(5 * time.Second)
	if n := f.joined(hostIdentity); n != 1 {
		t.Fatalf("%d joins", n)
	}
}

func TestALeaveOnAReplacedSocketIsIgnored(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e := join(t, f, hostIdentity)
	e.watch()
	old, first := f.live(hostIdentity), e.cur.Load()
	old.keep()
	old.closeSocket()
	within(t, 3*time.Second, "a rejoin", func() bool {
		return f.joined(hostIdentity) == 2 && f.subscribed(hostIdentity)
	})
	old.sendLeave("SERVER_SHUTDOWN")
	e.onFrame(first, serverFrame{Kind: frameLeave})
	time.Sleep(2 * time.Second)
	if n := f.joined(hostIdentity); n != 2 {
		t.Fatalf("%d joins", n)
	}
}

func TestAGuestRejoinsWhenItsHostLeaves(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host := join(t, f, hostIdentity)
	g := join(t, f, guest(0))
	host.watch()
	g.watch()
	name := peerName(fakeRoom)
	eventually(t, "the guest in the roster", func() bool { return host.HasPeer() })
	if err := g.ConfirmPeer(name("PA_" + hostIdentity)); err != nil {
		t.Fatal(err)
	}
	if err := host.ConfirmPeer(name("PA_" + guest(0))); err != nil {
		t.Fatal(err)
	}
	f.participantGone(guest(1))
	f.participantGone(guest(0))
	time.Sleep(500 * time.Millisecond)
	if g.refreshes.Load() != 0 || host.refreshes.Load() != 0 {
		t.Fatalf("refreshes: guest %d, host %d", g.refreshes.Load(), host.refreshes.Load())
	}
	f.participantGone(hostIdentity)
	within(t, 500*time.Millisecond, "a refresh", func() bool { return g.refreshes.Load() == 1 })
}

func TestAHostBackUnderANewSidIsOneRejoin(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	join(t, f, hostIdentity)
	g := join(t, f, guest(0))
	g.watch()
	if err := g.ConfirmPeer(peerName(fakeRoom)("PA_" + hostIdentity)); err != nil {
		t.Fatal(err)
	}
	f.participantBack(hostIdentity)
	within(t, 3*time.Second, "a rejoin", func() bool {
		return f.joined(guest(0)) == 2 && f.subscribed(guest(0))
	})
	f.live(guest(0)).sendLeft(hostIdentity, "PA_"+hostIdentity)
	time.Sleep(time.Second)
	if n := f.joined(guest(0)); n != 2 {
		t.Fatalf("%d joins", n)
	}
}

func TestAGuestThatRejoinsIsANewPeerOfTheHost(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host := join(t, f, hostIdentity)
	g := join(t, f, guest(0))
	g.watch()
	name := peerName(fakeRoom)
	before, after := name("PA_"+guest(0)), name("PA_"+guest(0)+"b")
	eventually(t, "the guest", func() bool { return host.SendTo(before, []byte("x")) == nil })
	f.live(guest(0)).closeSocket()
	within(t, 3*time.Second, "a rejoin", func() bool {
		return f.joined(guest(0)) == 2 && f.subscribed(guest(0)) && g.CanSend()
	})
	eventually(t, "the old id to end", func() bool {
		return errors.Is(host.SendTo(before, []byte("x")), ErrDestinationEnded)
	})
	if err := g.Send([]byte("again")); err != nil {
		t.Fatal(err)
	}
	if got := take(t, host.data, after, 5); string(got) != "again" {
		t.Fatalf("got %q", got)
	}
	for len(g.data) > 0 {
		<-g.data
	}
	if err := host.SendTo(after, []byte("welcome back")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reply", func() bool { return string(next(t, g.data).data) == "welcome back" })
}

func TestTwoHostsWithOnePairStepBack(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	first, second := newEnd(t, f, hostIdentity, "a"), newEnd(t, f, hostIdentity, "b")
	first.connect()
	first.watch()
	second.connect()
	second.watch()
	time.Sleep(6 * time.Second)
	a, b := f.replacements(roomData(hostIdentity, "a")), f.replacements(roomData(hostIdentity, "b"))
	if a > 3 || b > 3 || a+b < 2 {
		t.Fatalf("replaced %d and %d times", a, b)
	}
}
