package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/handshake"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// endedWith reports the reason the session ended for good with.
func (e *end) endedWith() chan string {
	out := make(chan string, 1)
	e.SetEndedCallback(func(reason string) { out <- reason })
	return out
}

func failing(err error) func() (engine.Credentials, error) {
	return func() (engine.Credentials, error) { return engine.Credentials{}, err }
}

// clocked is a connected end on a fake clock.
func clocked(t *testing.T, f *fakeSFU, identity string) (*end, *fakeClock) {
	t.Helper()
	e := newEnd(t, f, identity, "a")
	clock := &fakeClock{}
	clock.use(e)
	e.connect()
	eventually(t, "the channels toward "+identity, func() bool { return f.subscribed(identity) })
	e.refreshes.Store(0)
	return e, clock
}

// broken is a connected end with a fake clock whose refreshes answer answer,
// with its current call just lost.
func broken(t *testing.T, identity string, answer func() (engine.Credentials, error)) (*end, chan string) {
	t.Helper()
	f := newFakeSFU(t)
	e, clock := clocked(t, f, identity)
	clock.advance(shortJoin)
	ended := e.endedWith()
	e.onRefresh(answer)
	e.watch()
	e.Reconnect("test")
	return e, ended
}

func TestTheRejoinsRunOut(t *testing.T) {
	t.Parallel()
	e, ended := broken(t, hostIdentity, failing(authbx.ErrUnreachable))
	select {
	case <-ended:
	case <-time.After(20 * time.Second):
		t.Fatalf("no end after %d tries", e.refreshes.Load())
	}
	if n := e.refreshes.Load(); n != maxReconnects+1 {
		t.Fatalf("%d tries", n)
	}
	if !e.closed.Load() {
		t.Fatal("the session is still open")
	}
}

func TestAGoneConferenceEndsAGuestAtTheSecondAnswer(t *testing.T) {
	t.Parallel()
	e, ended := broken(t, guest(0), failing(authbx.ErrConferenceGone))
	select {
	case <-ended:
	case <-time.After(20 * time.Second):
		t.Fatalf("no end after %d tries", e.refreshes.Load())
	}
	if n := e.refreshes.Load(); n != 2 {
		t.Fatalf("%d tries", n)
	}
}

//nolint:paralleltest // takes the process log
func TestAFailedRejoinIsSaidWhenItsClassChanges(t *testing.T) {
	out := captureLog(t)
	logger.SetVerbose(false)
	var tries atomic.Int32
	e, _ := broken(t, hostIdentity, func() (engine.Credentials, error) {
		switch n := tries.Add(1); {
		case n <= 3:
			return engine.Credentials{}, authbx.ErrUnreachable
		case n <= 5:
			return engine.Credentials{}, authbx.ErrPairRefused
		}
		return creds(hostIdentity, "a", fakeMediaURL), nil
	})
	eventually(t, "a sixth try", func() bool { return tries.Load() == 6 })
	_ = e.Close()
	if n := strings.Count(out.String(), "bitrix24: rejoin failed"); n != 2 {
		t.Fatalf("%d lines:\n%s", n, out.String())
	}
}

func TestAShortJoinWaitsBeforeTheNext(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e, clock := clocked(t, f, hostIdentity)
	e.watch()
	for i := range 3 {
		f.live(hostIdentity).sendLeave("SERVER_SHUTDOWN")
		within(t, 3*time.Second, "a rejoin", func() bool {
			return f.joined(hostIdentity) == i+2 && f.subscribed(hostIdentity)
		})
	}
	if want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}; !slices.Equal(clock.slept(), want) {
		t.Fatalf("waits %v", clock.slept())
	}
}

func TestAJoinThatHeldOrLostItsHostDoesNotWait(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host, held := clocked(t, f, hostIdentity)
	g, lost := clocked(t, f, guest(0))
	host.watch()
	g.watch()
	if err := g.ConfirmPeer(peerName(fakeRoom)("PA_" + hostIdentity)); err != nil {
		t.Fatal(err)
	}
	f.participantGone(hostIdentity)
	within(t, 3*time.Second, "the guest's rejoin", func() bool {
		return f.joined(guest(0)) == 2 && f.subscribed(guest(0))
	})
	held.advance(shortJoin)
	f.live(hostIdentity).sendLeave("SERVER_SHUTDOWN")
	within(t, 3*time.Second, "the host's rejoin", func() bool { return f.joined(hostIdentity) == 2 })
	if len(held.slept()) != 0 || len(lost.slept()) != 0 {
		t.Fatalf("waits %v and %v", held.slept(), lost.slept())
	}
}

func TestCloseEndsARefreshInFlight(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e, _ := clocked(t, f, guest(0))
	hang := make(chan struct{})
	e.mu.Lock()
	e.hang = hang
	e.mu.Unlock()
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		e.WatchConnection(context.Background())
	}()
	e.Reconnect("test")
	<-hang
	_ = e.Close()
	select {
	case <-watched:
	case <-time.After(3 * time.Second):
		t.Fatal("the refresh outlived the session")
	}
}

func TestARejoinDoesNotWaitForTheOldPeerConnections(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e := newEnd(t, f, hostIdentity, "a")
	(&fakeClock{}).use(e)
	var closed atomic.Int32
	e.closePeer = func(pc *webrtc.PeerConnection) error {
		time.Sleep(800 * time.Millisecond)
		defer closed.Add(1)
		return pc.Close()
	}
	e.connect()
	eventually(t, "the channels", func() bool { return f.subscribed(hostIdentity) })
	e.watch()
	f.live(hostIdentity).closeSocket()
	within(t, time.Second, "a rejoin", func() bool { return f.joined(hostIdentity) == 2 })
	eventually(t, "the channels again", func() bool { return f.subscribed(hostIdentity) })
	_ = e.Close()
	// Two attempts, two peer connections each, one after the other.
	if n := closed.Load(); n != 4 {
		t.Fatalf("Close returned with %d of 4 peer connections closed", n)
	}
}

func TestTurnsServersAreDropped(t *testing.T) {
	t.Parallel()
	got := iceConfig([]webrtc.ICEServer{
		{URLs: []string{"turn:192.0.2.10:3478?transport=udp", "turns:turn.example.test:443?transport=tcp"},
			Username: "u1", Credential: "c1"},
		{URLs: []string{"TURNS:turn.example.test:443?transport=tcp"}, Username: "u1", Credential: "c1"},
	})
	if len(got.ICEServers) != 1 ||
		!slices.Equal(got.ICEServers[0].URLs, []string{"turn:192.0.2.10:3478?transport=udp"}) {
		t.Fatalf("servers = %+v", got.ICEServers)
	}
}

func TestASecondJoinIsIgnored(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	e := join(t, f, hostIdentity)
	c := e.cur.Load()
	pub := c.peerConnection(targetPublisher)
	e.onFrame(c, serverFrame{Kind: frameJoin, Join: &joinInfo{SID: "PA_other"}})
	if c.peerConnection(targetPublisher) != pub || c.plane.Local() != "PA_"+hostIdentity {
		t.Fatalf("the second join was taken: local %q", c.plane.Local())
	}
}

func TestQueuedCandidatesAreCapped(t *testing.T) {
	t.Parallel()
	c := newCall(1, fakeMediaURL, nil)
	candidate := webrtc.ICECandidateInit{Candidate: fakeCandidate}
	for i := range 200 {
		c.addRemote(&trickleInfo{Target: []string{targetPublisher, targetSubscriber}[i%2], Candidate: &candidate})
	}
	if n := len(c.waiting[targetPublisher]) + len(c.waiting[targetSubscriber]); n != 64 {
		t.Fatalf("%d candidates queued", n)
	}
}

//nolint:paralleltest // takes the process log
func TestABadSignalSaysWhatWasBad(t *testing.T) {
	f := newFakeSFU(t)
	out := captureLog(t)
	e := join(t, f, hostIdentity)
	logger.SetVerbose(true)
	c := e.cur.Load()
	e.onFrame(c, serverFrame{Kind: frameAnswer,
		SDP: &webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: "not a description"}})
	if !strings.Contains(out.String(), "bitrix24: bad signal: ") {
		t.Fatalf("no cause in the log:\n%s", out.String())
	}
}

// A host that comes back after the guest stopped saying hello is met at once,
// and not at the client's next try half a minute later. Found live.
func TestAGuestAsksAgainWhenSomebodyComes(t *testing.T) {
	t.Parallel()
	if helloRun <= handshake.DefaultTimeout {
		t.Fatalf("a newcomer %v after a hello would cut it short, it runs %v", helloRun, handshake.DefaultTimeout)
	}
	f := newFakeSFU(t)
	e, clock := clocked(t, f, guest(0))
	var asked atomic.Int32
	e.SetReconnectCallback(func() { asked.Add(1) })
	comes := func(want int32, why string) {
		t.Helper()
		before := e.cur.Load().plane.RemoteIdentities()
		rising := want > asked.Load()
		f.participantBack(hostIdentity)
		eventually(t, "newcomer", func() bool {
			return !slices.Equal(before, e.cur.Load().plane.RemoteIdentities())
		})
		if rising {
			eventually(t, why, func() bool { return asked.Load() == want })
			return
		}
		time.Sleep(50 * time.Millisecond) // the word of it follows the roster
		if n := asked.Load(); n != want {
			t.Fatalf("%s: asked %d times, want %d", why, n, want)
		}
	}
	confirm := func() {
		t.Helper()
		if err := e.ConfirmPeer(peerName(e.room)(e.cur.Load().plane.RemoteIdentities()[0])); err != nil {
			t.Fatal(err)
		}
	}
	clock.advance(helloRun)
	comes(0, "before any host has answered")
	confirm()
	e.ResetPeer()
	comes(1, "after the hello")
	comes(1, "while the next hello runs")
	clock.advance(helloRun)
	confirm()
	f.participantBack(guest(1))
	eventually(t, "second guest", func() bool { return len(e.cur.Load().plane.RemoteIdentities()) == 2 })
	time.Sleep(50 * time.Millisecond)
	if n := asked.Load(); n != 1 {
		t.Fatalf("asked %d times with a host confirmed", n)
	}
	e.ResetPeer()
	e.cur.Load().fail(errAsked)
	comes(1, "on a call that has failed")
}

//nolint:paralleltest // takes the process log
func TestTheSameFailureIsAWarningOnce(t *testing.T) {
	out := captureLog(t)
	e := newEnd(t, newFakeSFU(t), hostIdentity, "a")
	for _, text := range []string{"dial refused", "dial refused", "dial timed out"} {
		e.sayFailed(errors.New(text)) // no class names it
	}
	if n := strings.Count(out.String(), "rejoin failed"); n != 2 {
		t.Fatalf("%d warnings:\n%s", n, out.String())
	}
}
