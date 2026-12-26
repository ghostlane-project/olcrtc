package bitrix24

// ai-generated: the whole file.

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

const fakeRoom = "acme.bitrix24.ru/abcd1234"

var (
	_ engine.Session             = (*Session)(nil)
	_ engine.PeerSession         = (*Session)(nil)
	_ engine.DatagramSession     = (*Session)(nil)
	_ engine.PeerDatagramSession = (*Session)(nil)
	_ engine.PeerReadySession    = (*Session)(nil)
	_ engine.PeerIdentity        = (*Session)(nil)
	_ engine.PeerResetter        = (*Session)(nil)
	_ engine.PeerRetirer         = (*Session)(nil)
)

type got struct {
	peer string
	data []byte
}

type end struct {
	*Session
	t         *testing.T
	identity  string
	refreshes atomic.Int32
	data      chan got
	datagrams chan got

	mu sync.Mutex
	// answer, when set, answers in place of the credentials.
	answer func() (engine.Credentials, error)
	// hang, when set, makes a refresh wait for its context.
	hang chan struct{}
}

func creds(identity, tag, mediaURL string) engine.Credentials {
	role := authbx.RoleGuest
	if identity == hostIdentity {
		role = authbx.RoleHost
	}
	return engine.Credentials{URL: mediaURL, Token: roomData(identity, tag), Extra: map[string]string{
		authbx.CredentialKeyOrigin: fakeOrigin,
		authbx.CredentialKeyRole:   role,
		authbx.CredentialKeyRoom:   fakeRoom,
	}}
}

func (e *end) onRefresh(fn func() (engine.Credentials, error)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.answer = fn
}

// newEnd is a session on the fake, not yet connected.
func newEnd(t *testing.T, f *fakeSFU, identity, tag string) *end {
	t.Helper()
	e := &end{t: t, identity: identity, data: make(chan got, 4096), datagrams: make(chan got, 64)}
	c := creds(identity, tag, fakeMediaURL)
	session, err := New(context.Background(), engine.Config{
		URL: c.URL, Token: c.Token, Extra: c.Extra,
		OnPeerData:     func(peer string, b []byte) { e.data <- got{peer, bytes.Clone(b)} },
		OnPeerDatagram: func(peer string, b []byte) { e.datagrams <- got{peer, bytes.Clone(b)} },
		Refresh: func(ctx context.Context) (engine.Credentials, error) {
			e.refreshes.Add(1)
			e.mu.Lock()
			fn, hang := e.answer, e.hang
			e.mu.Unlock()
			if hang != nil {
				close(hang)
				<-ctx.Done()
				return engine.Credentials{}, ctx.Err()
			}
			if fn != nil {
				return fn()
			}
			return creds(identity, tag, fakeMediaURL), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Session = session.(*Session)
	e.dialer = f.dialer
	e.tune = loopback
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func (e *end) connect() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := e.Connect(ctx); err != nil {
		e.t.Fatalf("%s connect: %v", e.identity, err)
	}
}

// join connects a new end and waits for the fake's channels toward it.
func join(t *testing.T, f *fakeSFU, identity string) *end {
	t.Helper()
	e := newEnd(t, f, identity, "a")
	e.connect()
	eventually(t, "the channels toward "+identity, func() bool { return f.subscribed(identity) })
	return e
}

func guest(i int) string { return strconv.Itoa(7700771 + i) }

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("no %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func next(t *testing.T, ch chan got) got {
	t.Helper()
	select {
	case g := <-ch:
		return g
	case <-time.After(15 * time.Second):
		t.Fatal("nothing arrived")
		return got{}
	}
}

// take reads n bytes that all have to be from peer.
func take(t *testing.T, ch chan got, peer string, n int) []byte {
	t.Helper()
	var out []byte
	for len(out) < n {
		g := next(t, ch)
		if g.peer != peer {
			t.Fatalf("from %q, want %q", g.peer, peer)
		}
		out = append(out, g.data...)
	}
	return out
}

func pattern(n, seed int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*7 + seed) & 0xff)
	}
	return out
}

func TestAHostAndAGuestCarryBytesBothWays(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host, g := join(t, f, hostIdentity), join(t, f, guest(0))
	hostID, guestID := peerName(fakeRoom)("PA_"+hostIdentity), peerName(fakeRoom)("PA_"+guest(0))
	if host.LocalPeerID() != hostID || g.LocalPeerID() != guestID {
		t.Fatalf("local ids %q %q", host.LocalPeerID(), g.LocalPeerID())
	}
	big := pattern(1<<20, 1)
	for chunk := big; len(chunk) > 0; {
		n := min(len(chunk), 16<<10)
		if err := g.Send(chunk[:n]); err != nil {
			t.Fatal(err)
		}
		chunk = chunk[n:]
	}
	if !bytes.Equal(take(t, host.data, guestID, len(big)), big) {
		t.Fatal("the bytes arrived changed")
	}
	if err := host.SendTo(guestID, []byte("back")); err != nil {
		t.Fatal(err)
	}
	if string(take(t, g.data, hostID, 4)) != "back" {
		t.Fatal("wrong reply")
	}
	if err := g.SendDatagram([]byte("up")); err != nil {
		t.Fatal(err)
	}
	if d := next(t, host.datagrams); d.peer != guestID || string(d.data) != "up" {
		t.Fatalf("datagram %+v", d)
	}
	if err := host.SendDatagramTo(guestID, []byte("down")); err != nil {
		t.Fatal(err)
	}
	if d := next(t, g.datagrams); d.peer != hostID || string(d.data) != "down" {
		t.Fatalf("datagram %+v", d)
	}
}

// The media server drops what is sent to a participant whose channels it has
// not opened, so an end is up only once the first reply can reach it.
func TestAnEndIsUpOnceItCanBeAnswered(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host := join(t, f, hostIdentity)
	const after = 500 * time.Millisecond
	f.mu.Lock()
	f.channelsAfter = after
	f.mu.Unlock()
	g := newEnd(t, f, guest(0), "a")
	// By the clock: the media server's own channels read open a moment after
	// the guest saw them open.
	start := time.Now()
	g.connect()
	if took := time.Since(start); took < after {
		t.Fatalf("up after %s, before the media server can reach it", took)
	}
	if err := host.SendTo(g.LocalPeerID(), []byte("welcome")); err != nil {
		t.Fatal(err)
	}
	if string(take(t, g.data, host.LocalPeerID(), 7)) != "welcome" {
		t.Fatal("wrong reply")
	}
}

func TestThePublisherOffersDataAndNoTrack(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	join(t, f, hostIdentity)
	eventually(t, "two publisher channels", func() bool {
		_, channels := f.publisherSeen()
		return len(channels) == 2
	})
	offers, channels := f.publisherSeen()
	if len(offers) != 1 || strings.Count(offers[0], "m=application") != 1 ||
		strings.Contains(offers[0], "m=audio") || strings.Contains(offers[0], "m=video") {
		t.Fatalf("offers = %q", offers)
	}
	for _, c := range channels {
		switch {
		case c.label == "_reliable" && c.ordered && c.maxRetransmits == nil:
		case c.label == "_lossy" && c.ordered && c.maxRetransmits != nil && *c.maxRetransmits == 0:
		default:
			t.Errorf("channel %+v", c)
		}
	}
}

func TestTenGuestsEachGetTheirOwnBytes(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	host := join(t, f, hostIdentity)
	guests := make([]*end, 10)
	for i := range guests {
		guests[i] = join(t, f, guest(i))
	}
	hostID := peerName(fakeRoom)("PA_" + hostIdentity)
	for i, g := range guests {
		id := g.LocalPeerID()
		eventually(t, "the guest in the host's roster", func() bool {
			return host.SendTo(id, pattern(4<<10, i)) == nil
		})
	}
	for i, g := range guests {
		if !bytes.Equal(take(t, g.data, hostID, 4<<10), pattern(4<<10, i)) {
			t.Fatalf("guest %d got other bytes", i)
		}
		if len(g.data) != 0 {
			t.Fatalf("guest %d got more than its own", i)
		}
	}
}

func TestFreshCredentialsAreUsedAndStaleOnesRefreshed(t *testing.T) {
	t.Parallel()
	for after, want := range map[time.Duration]int32{time.Second: 0, 11 * time.Second: 1} {
		f := newFakeSFU(t)
		e := newEnd(t, f, hostIdentity, "a")
		born := e.born
		e.now = func() time.Time { return born.Add(after) }
		e.connect()
		if n := e.refreshes.Load(); n != want {
			t.Errorf("%s after New: %d refreshes, want %d", after, n, want)
		}
	}
}

func stale(e *end) {
	born := e.born
	e.now = func() time.Time { return born.Add(time.Minute) }
}

func TestRoomNotFoundAtTheUpgradeRejoinsAtOnce(t *testing.T) {
	t.Parallel()
	f := newFakeSFU(t)
	f.refuseUpgrades(1)
	e := newEnd(t, f, hostIdentity, "a")
	stale(e)
	var at []time.Time
	e.onRefresh(func() (engine.Credentials, error) {
		at = append(at, time.Now())
		return creds(hostIdentity, "a", fakeMediaURL), nil
	})
	e.connect()
	if len(at) != 2 || at[1].Sub(at[0]) > 100*time.Millisecond+time.Second/2 || f.dials() != 2 {
		t.Fatalf("refreshes at %v, %d dials", at, f.dials())
	}
	twice := newFakeSFU(t)
	twice.refuseUpgrades(2)
	other := newEnd(t, twice, hostIdentity, "a")
	stale(other)
	if err := other.Connect(context.Background()); err == nil {
		t.Fatal("two 404s joined")
	}
	if other.refreshes.Load() != 2 || twice.dials() != 2 {
		t.Fatalf("%d refreshes, %d dials", other.refreshes.Load(), twice.dials())
	}
}

func TestPeerNameIsTheSameOnBothEnds(t *testing.T) {
	t.Parallel()
	name := peerName(fakeRoom)("PA_" + hostIdentity)
	if len(name) != 18 || !strings.HasPrefix(name, "bx") || strings.Contains(name, hostIdentity) {
		t.Fatalf("name = %q", name)
	}
	f := newFakeSFU(t)
	g := join(t, f, guest(0))
	host := join(t, f, hostIdentity)
	if err := host.Send([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	if from := next(t, g.data).peer; from != name || host.LocalPeerID() != name {
		t.Fatalf("the guest sees %q, the host is %q, want %q", from, host.LocalPeerID(), name)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLog takes the process log for a test that is not parallel.
func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	out := &lockedBuffer{}
	verbose := logger.IsVerbose()
	log.SetOutput(out)
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		logger.SetVerbose(verbose)
	})
	return out
}

//nolint:paralleltest // takes the process log
func TestTheSiteIsSaidWhenItChanges(t *testing.T) {
	site := func(label string) string { return fmt.Sprintf("wss://%s.example.test/rtc", label) }
	if siteOf(site("media-a-ru02-001")) != "ru02" || siteOf(fakeMediaURL) != "other" {
		t.Fatalf("siteOf = %q %q", siteOf(site("media-a-ru02-001")), siteOf(fakeMediaURL))
	}
	f := newFakeSFU(t)
	out := captureLog(t)
	e := newEnd(t, f, hostIdentity, "a")
	stale(e)
	for _, label := range []string{"media-a-ru02-001", "media-b-ru02-007", "media-a-ru01-001"} {
		e.onRefresh(func() (engine.Credentials, error) {
			return creds(hostIdentity, "a", site(label)), nil
		})
		e.connect()
	}
	text := out.String()
	if strings.Count(text, "bitrix24: media site ru02") != 1 || strings.Count(text, "bitrix24: media site ru01") != 1 ||
		strings.Contains(text, "example") {
		t.Fatalf("log:\n%s", text)
	}
}
