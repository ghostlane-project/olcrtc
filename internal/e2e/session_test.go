package e2e

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/client"
	cryptopkg "github.com/openlibrecommunity/olcrtc/internal/crypto"
	"github.com/openlibrecommunity/olcrtc/internal/engine"
	enginebuiltin "github.com/openlibrecommunity/olcrtc/internal/engine/builtin"
	"github.com/openlibrecommunity/olcrtc/internal/server"
)

// A session's own keys, end to end: a server with an identity and a client
// that may pin it, over the memory room.

type sessionRoom struct {
	t        *testing.T
	ctx      context.Context
	provider string
	room     *memoryRoom
	mu       sync.Mutex
	sent     map[*memoryStream][][]byte
}

func newSessionRoom(t *testing.T) *sessionRoom {
	t.Helper()
	provider, room := registerMemoryProvider(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r := &sessionRoom{t: t, ctx: ctx, provider: provider, room: room, sent: map[*memoryStream][][]byte{}}
	room.tap = func(from *memoryStream, data []byte) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.sent[from] = append(r.sent[from], bytes.Clone(data))
	}
	return r
}

// peerStream is a memory stream in a room whose engine addresses its
// participants, so that a server on it keeps a session per client.
type peerStream struct {
	*memoryStream
	onDatagram     func([]byte)
	onPeerDatagram func(string, []byte)
}

var peerDatagrams sync.Map // *memoryStream -> *peerStream

func (s *peerStream) DatagramCanSend() bool { return s.isConnected() }

func (s *peerStream) SendDatagram(data []byte) error {
	s.room.mu.Lock()
	others := append([]*memoryStream(nil), s.room.joined...)
	s.room.mu.Unlock()
	for _, stream := range others {
		if stream != s.memoryStream {
			s.datagramTo(stream, data)
		}
	}
	return nil
}

func (s *peerStream) SendDatagramTo(peerID string, data []byte) error {
	if to := s.find(peerID); to != nil {
		s.datagramTo(to, data)
	}
	return nil
}

func (s *peerStream) datagramTo(to *memoryStream, data []byte) {
	other, ok := peerDatagrams.Load(to)
	if !ok || !to.isConnected() {
		return
	}
	peer, ok := other.(*peerStream)
	switch {
	case !ok:
	case peer.onPeerDatagram != nil:
		peer.onPeerDatagram(s.id, bytes.Clone(data))
	case peer.onDatagram != nil:
		peer.onDatagram(bytes.Clone(data))
	}
}

func (s *peerStream) find(peerID string) *memoryStream {
	s.room.mu.Lock()
	defer s.room.mu.Unlock()
	for stream := range s.room.streams {
		if stream.id == peerID {
			return stream
		}
	}
	return nil
}

func (s *peerStream) SendTo(peerID string, data []byte) error {
	if to := s.find(peerID); to != nil {
		to.deliver(bytes.Clone(data))
	}
	return nil
}

func newPeerSessionRoom(t *testing.T) *sessionRoom {
	t.Helper()
	r := newSessionRoom(t)
	r.provider += "-peers"
	enginebuiltin.Register(r.provider, func(_ context.Context, cfg enginebuiltin.Config) (engine.Session, error) {
		stream := newMemoryStream(r.room, cfg.OnData)
		stream.onPeerData = cfg.OnPeerData
		peer := &peerStream{memoryStream: stream, onDatagram: cfg.OnDatagram, onPeerDatagram: cfg.OnPeerDatagram}
		peerDatagrams.Store(stream, peer)
		r.room.mu.Lock()
		defer r.room.mu.Unlock()
		stream.id = "participant-" + strconv.Itoa(len(r.room.joined))
		r.room.streams[stream] = struct{}{}
		r.room.joined = append(r.room.joined, stream)
		return peer, nil
	})
	return r
}

func (r *sessionRoom) stream(i int) *memoryStream {
	r.room.mu.Lock()
	defer r.room.mu.Unlock()
	return r.room.joined[i]
}

func (r *sessionRoom) frames(s *memoryStream) [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.sent[s]...)
}

type servedSessions struct{ opened, closed atomic.Int32 }

func (r *sessionRoom) serve(transportName string, identity ed25519.PrivateKey) (*servedSessions, *memoryStream) {
	r.t.Helper()
	r.room.mu.Lock()
	n := len(r.room.joined)
	r.room.mu.Unlock()
	served := &servedSessions{}
	go func() {
		_ = server.Run(r.ctx, server.Config{
			Transport: transportName, TransportOptions: e2eTransportOptions(transportName),
			Provider: r.provider, RoomURL: testRoom, KeyHex: testKeyHex, Identity: identity,
			UnsafeAllowPrivateTargets: true, DNSServer: localDNSServer,
			OnSessionOpen:  func(string, string, map[string]any) { served.opened.Add(1) },
			OnSessionClose: func(string, string) { served.closed.Add(1) },
		})
	}()
	r.room.waitConnected(r.t, n+1)
	return served, r.stream(n)
}

func (r *sessionRoom) dial(transportName, serverKey, device string, sessions *atomic.Int32) string {
	r.t.Helper()
	socksAddr := freeLocalAddr(r.ctx, r.t)
	ready := make(chan struct{})
	failed := make(chan error, 1)
	go func() {
		failed <- client.RunWithReady(r.ctx, client.Config{
			Transport: transportName, TransportOptions: e2eTransportOptions(transportName),
			Provider: r.provider, RoomURL: testRoom, KeyHex: testKeyHex, ServerKey: serverKey,
			DeviceID: device, LocalAddr: socksAddr, DNSServer: localDNSServer,
			OnSessionOpen: func(string) {
				if sessions != nil {
					sessions.Add(1)
				}
			},
		}, func() { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-failed:
		r.t.Fatalf("client: %v", err)
	case <-time.After(30 * time.Second):
		r.t.Fatal("client not ready")
	}
	return socksAddr
}

func testIdentity(seed byte) ed25519.PrivateKey {
	return ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
}

func eventually(t *testing.T, what string, within time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s", within, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// openable counts the frames the room key opens, out of frames.
func openable(t *testing.T, frames [][]byte, role cryptopkg.Role) int {
	t.Helper()
	key, err := hex.DecodeString(testKeyHex)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := cryptopkg.NewKeySet(key, role)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, frame := range frames {
		if _, err := keys.Open(frame, []byte("olcrtc/muxconn/v2/data")); err == nil {
			n++
		}
	}
	return n
}

// What the room saw of a session stays shut to whoever later has the key:
// only the handshake's own records open under it.
func TestARecordedSessionDoesNotOpenWithTheRoomKey(t *testing.T) {
	// Each echo waits for its answer, so it is one record at least each way.
	// It is three on an idle machine, fewer where writes meet in one record.
	const echoes = 40
	for _, pinned := range []bool{false, true} {
		r := newSessionRoom(t)
		identity := testIdentity(1)
		_, serverStream := r.serve(transportData, identity)
		pin := ""
		if pinned {
			pin = cryptopkg.PublicHex(identity)
		}
		socks := r.dial(transportData, pin, testClientDeviceID, nil)
		echo := startEchoServer(t)
		for range echoes {
			echoOnce(t, socks, echo, "olcrtc-shut")
		}
		clientFrames, serverFrames := r.frames(r.stream(1)), r.frames(serverStream)
		// The client's hello stream, and the welcome: a handful, however
		// much the session carried.
		if n := openable(t, clientFrames, cryptopkg.Server); n == 0 || n > 4 || len(clientFrames) < echoes {
			t.Fatalf("pinned %v: the room key opens %d of the client's %d records", pinned, n, len(clientFrames))
		}
		if n := openable(t, serverFrames, cryptopkg.Client); n == 0 || n > 6 || len(serverFrames) < echoes {
			t.Fatalf("pinned %v: the room key opens %d of the server's %d records", pinned, n, len(serverFrames))
		}
	}
}

// A second holder of the room key answers first: a client that pins the
// server never takes it.
func TestAPinnedClientWaitsForTheServerThatProvesItself(t *testing.T) {
	r := newSessionRoom(t)
	identity := testIdentity(1)
	served, serverStream := r.serve(transportData, identity)
	serverStream.mu.Lock()
	serverStream.delay = 300 * time.Millisecond
	serverStream.mu.Unlock()
	impostor, _ := r.serve(transportData, testIdentity(2))
	socks := r.dial(transportData, cryptopkg.PublicHex(identity), testClientDeviceID, nil)
	serverStream.mu.Lock()
	serverStream.delay = 0
	serverStream.mu.Unlock()
	echoOnce(t, socks, startEchoServer(t), "olcrtc-pinned")
	if impostor.opened.Load() != 1 || served.opened.Load() != 1 {
		t.Fatalf("hellos answered: impostor %d, server %d", impostor.opened.Load(), served.opened.Load())
	}
}

// Without a pin it is as it always was: whoever answers first is the server.
func TestAnUnpinnedClientTakesTheFirstAnswer(t *testing.T) {
	r := newSessionRoom(t)
	_, serverStream := r.serve(transportData, testIdentity(1))
	serverStream.mu.Lock()
	serverStream.delay = 500 * time.Millisecond
	serverStream.mu.Unlock()
	_, first := r.serve(transportData, nil)
	socks := r.dial(transportData, "", testClientDeviceID, nil)
	echoOnce(t, socks, startEchoServer(t), "olcrtc-first")
	if openable(t, r.frames(first), cryptopkg.Client) == 0 {
		t.Fatal("the second server never answered")
	}
}

func smuxFrame(cmd byte, stream uint32, body []byte) []byte {
	out := make([]byte, 8, 8+len(body))
	out[0], out[1] = 2, cmd
	binary.LittleEndian.PutUint16(out[2:], uint16(len(body))) //nolint:gosec // short
	binary.LittleEndian.PutUint32(out[4:], stream)
	return append(out, body...)
}

// Records somebody else seals with the room key, sent into a running session,
// neither end takes: streams are not closed, the session is not ended, and no
// other starts in its place.
func TestInjectedRoomKeyRecordsAreNotTaken(t *testing.T) {
	r := newSessionRoom(t)
	served, serverStream := r.serve(transportData, testIdentity(1))
	var sessions atomic.Int32
	socks := r.dial(transportData, "", testClientDeviceID, &sessions)
	echo := startEchoServer(t)
	echoOnce(t, socks, echo, "olcrtc-before")
	clientStream := r.stream(1)

	key, err := hex.DecodeString(testKeyHex)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []struct {
		role cryptopkg.Role
		to   *memoryStream
	}{{cryptopkg.Client, serverStream}, {cryptopkg.Server, clientStream}} {
		keys, err := cryptopkg.NewKeySet(key, target.role)
		if err != nil {
			t.Fatal(err)
		}
		for _, plaintext := range [][]byte{
			smuxFrame(1, 3, nil), smuxFrame(0, 3, nil), smuxFrame(2, 3, []byte("\x00\x00\x00\x02{}")), {0},
			[]byte("not a frame at all"),
		} {
			record, err := keys.Seal(plaintext, []byte("olcrtc/muxconn/v2/data"))
			if err != nil {
				t.Fatal(err)
			}
			target.to.deliver(record)
		}
	}
	time.Sleep(200 * time.Millisecond)
	echoOnce(t, socks, echo, "olcrtc-after")
	if served.opened.Load() != 1 || served.closed.Load() != 0 || sessions.Load() != 1 {
		t.Fatalf("server opened %d closed %d, client sessions %d",
			served.opened.Load(), served.closed.Load(), sessions.Load())
	}
}

// A client that comes back under the same identity in the room says farewell
// to its old session and is answered at once, and nothing in the clear ties
// the two joins together.
func TestAClientThatRejoinsIsAnsweredAtOnce(t *testing.T) {
	t.Run("one link", func(t *testing.T) { rejoins(t, newSessionRoom(t)) })
	t.Run("routed peers", func(t *testing.T) { rejoins(t, newPeerSessionRoom(t)) })
}

func rejoins(t *testing.T, r *sessionRoom) {
	t.Helper()
	served, _ := r.serve(transportData, testIdentity(1))
	var sessions atomic.Int32
	socks := r.dial(transportData, "", testClientDeviceID, &sessions)
	echo := startEchoServer(t)
	echoOnce(t, socks, echo, "olcrtc-first-join")
	clientStream := r.stream(1)
	joins := []int{0}
	quiet := func() { // what the join has still to say is said
		time.Sleep(200 * time.Millisecond)
		joins = append(joins, len(r.frames(clientStream)))
	}
	quiet()

	for join := int32(2); join <= 3; join++ {
		clientStream.triggerReconnect()
		eventually(t, "the client has a new session", 8*time.Second, func() bool { return sessions.Load() == join })
		echoOnce(t, socks, echo, "olcrtc-rejoined")
		quiet()
	}
	if served.opened.Load() != 3 || served.closed.Load() != 2 {
		t.Fatalf("server opened %d closed %d", served.opened.Load(), served.closed.Load())
	}
	// The sixteen bytes after the magic and the counter are the sender's
	// prefix, one per lane and key set. A join uses none an earlier one did,
	// for the record that leaves the session before it either.
	frames := r.frames(clientStream)
	seenIn := map[string]int{}
	for join := 1; join < len(joins); join++ {
		for _, record := range frames[joins[join-1]:joins[join]] {
			prefix := string(record[12:28])
			if first, ok := seenIn[prefix]; ok && first != join {
				t.Fatalf("join %d carries a prefix of join %d, in a record of %d bytes", join, first, len(record))
			}
			seenIn[prefix] = join
		}
	}
}

// Two clients of one key, each on lanes of its own: the stream, the control
// stream and the datagrams of each run under its own session.
func TestTwoClientsOfOneKeyHaveSessionsOfTheirOwn(t *testing.T) {
	r := newPeerSessionRoom(t)
	identity := testIdentity(1)
	served, _ := r.serve(transportData, identity)
	echo, udpEcho := startEchoServer(t), startUDPEchoServer(t)
	pin := cryptopkg.PublicHex(identity)
	for i, device := range []string{"client-1", "client-2"} {
		socks := r.dial(transportData, pin, device, nil)
		echoOnce(t, socks, echo, "olcrtc-"+device)
		conn, tcp, relay := connectViaSOCKSUDP(t, socks)
		payload := []byte("datagram of " + device)
		if _, err := conn.WriteToUDP(buildSocksUDPPacket(t, udpEcho, payload), relay); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		buf := make([]byte, 2048)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("client %d datagram: %v", i+1, err)
		}
		if _, got := parseSocksUDPPacket(t, buf[:n]); !bytes.Equal(got, payload) {
			t.Fatalf("datagram = %q", got)
		}
		_ = conn.Close()
		_ = tcp.Close()
	}
	if served.opened.Load() != 2 || served.closed.Load() != 0 {
		t.Fatalf("server opened %d closed %d", served.opened.Load(), served.closed.Load())
	}
}

// A client that was killed says no farewell and starts again with nothing but
// the room key: it is served within its first handshake window.
func TestAClientStartedAgainAfterAKillIsServed(t *testing.T) {
	r := newSessionRoom(t)
	served, _ := r.serve(transportData, testIdentity(1))
	echo := startEchoServer(t)
	ctx, kill := context.WithCancel(r.ctx)
	defer kill()
	first := &sessionRoom{t: t, ctx: ctx, provider: r.provider, room: r.room}
	socks := first.dial(transportData, "", testClientDeviceID, nil)
	echoOnce(t, socks, echo, "olcrtc-killed")
	// Gone without a word: nothing it sends from here reaches the room.
	clientStream := r.stream(1)
	clientStream.mu.Lock()
	clientStream.closed = true
	clientStream.mu.Unlock()

	again := r.dial(transportData, "", "client-again", nil)
	echoOnce(t, again, echo, "olcrtc-started-again")
	if served.opened.Load() != 2 {
		t.Fatalf("server opened %d", served.opened.Load())
	}
}
