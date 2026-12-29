package muxconn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/crypto"
)

const testDatagramAAD = "olcrtc/udp/v1"

// switchFixture is a server's group over a one-key ring, and the client's two
// key sets: the room's and a session's.
type switchFixture struct {
	group         *PinGroup
	room          *crypto.KeySet
	session       *crypto.KeySet
	now           time.Time
	left          int
	serverSession *crypto.KeySet
}

func sessionSets(t *testing.T, key []byte, seed byte) (*crypto.KeySet, *crypto.KeySet) {
	t.Helper()
	var sets [2]*crypto.KeySet
	for i, role := range []crypto.Role{crypto.Client, crypto.Server} {
		room, err := crypto.NewKeySet(key, role)
		if err != nil {
			t.Fatal(err)
		}
		sets[i], err = room.Session(bytes.Repeat([]byte{seed}, 32), bytes.Repeat([]byte{seed}, 32))
		if err != nil {
			t.Fatal(err)
		}
	}
	return sets[0], sets[1]
}

func newSwitchFixture(t *testing.T) *switchFixture {
	t.Helper()
	key := bytes.Repeat([]byte{7}, 32)
	server, err := crypto.NewKeySet(key, crypto.Server)
	if err != nil {
		t.Fatal(err)
	}
	room, err := crypto.NewKeySet(key, crypto.Client)
	if err != nil {
		t.Fatal(err)
	}
	f := &switchFixture{
		group: NewPinGroup(crypto.SingleEntry(server, "id")), room: room, now: time.Unix(1000, 0),
	}
	f.group.now = func() time.Time { return f.now }
	f.group.SetLeftHandler(func(bool, []byte) { f.left++ })
	f.session, f.serverSession = sessionSets(t, key, 1)
	// The hello pins the group, under the room key, before anything is offered.
	f.want(t, f.room, controlRecordAAD, frame(2, 3, "hello"), "data")
	if !f.group.Offer(f.serverSession) {
		t.Fatal("offer refused")
	}
	return f
}

func frame(cmd byte, stream uint32, body string) []byte {
	out := make([]byte, 8, 8+len(body))
	out[0], out[1] = 2, cmd
	binary.LittleEndian.PutUint16(out[2:], uint16(len(body))) //nolint:gosec // short
	binary.LittleEndian.PutUint32(out[4:], stream)
	return append(out, body...)
}

func (f *switchFixture) deliver(t *testing.T, keys *crypto.KeySet, aad string, plaintext []byte) (string, error) {
	t.Helper()
	record, err := keys.Seal(plaintext, []byte(aad))
	if err != nil {
		t.Fatal(err)
	}
	out, kind, err := f.group.open(nil, record, []byte(aad))
	switch {
	case err != nil:
		return "refused", err
	case kind == recordLeft:
		f.group.peerLeft(false, nil)
		return "left", nil
	case kind == recordBack:
		if !bytes.Equal(out, plaintext) {
			t.Fatalf("handed on %x, sent %x", out, plaintext)
		}
		f.group.peerLeft(false, out)
		return "back", nil
	case kind == recordMarker:
		return "marker", nil
	}
	if !bytes.Equal(out, plaintext) {
		t.Fatalf("opened %x, sent %x", out, plaintext)
	}
	return "data", nil
}

func (f *switchFixture) want(t *testing.T, keys *crypto.KeySet, aad string, plaintext []byte, want string) {
	t.Helper()
	if got, err := f.deliver(t, keys, aad, plaintext); got != want {
		t.Fatalf("lane %s: %s (%v), want %s", aad, got, err, want)
	}
}

// The first record under the session keys, on whichever lane it comes, closes
// all of them to the room key: what has been said under it by then has been
// answered, and anything else is somebody else's.
func TestNoLaneTakesTheRoomKeyOnceSwitched(t *testing.T) {
	f := newSwitchFixture(t)
	f.want(t, f.room, controlRecordAAD, frame(2, 3, "hello"), "data")
	if f.group.Switched() {
		t.Fatal("switched on a room key record")
	}
	f.want(t, f.session, controlRecordAAD, nil, "marker")
	if !f.group.Switched() {
		t.Fatal("not switched by the client's first session record")
	}
	for _, aad := range []string{controlRecordAAD, dataRecordAAD, testDatagramAAD} {
		// A stream open, data on a stream, its end, a keepalive.
		for _, record := range [][]byte{frame(0, 3, ""), frame(2, 3, "forged"), frame(1, 3, ""), frame(3, 0, "")} {
			f.want(t, f.room, aad, record, "refused")
		}
	}
	if f.left != 0 {
		t.Fatal("a live session was given up")
	}
	f.want(t, f.session, dataRecordAAD, frame(0, 5, ""), "data")
	f.want(t, f.session, testDatagramAAD, []byte("datagram"), "data")
	_, err := f.deliver(t, f.room, dataRecordAAD, frame(1, 5, ""))
	if !errors.Is(err, crypto.ErrAuthentication) {
		t.Fatalf("a refused record reads as %v", err)
	}
}

// The client switches at the welcome, and hears nothing under the room key
// from there: not on the lane the server has not written on yet, either.
func TestAClientHearsNoRoomKeyFromTheWelcomeOn(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	room, err := crypto.NewKeySet(key, crypto.Client)
	if err != nil {
		t.Fatal(err)
	}
	server, err := crypto.NewKeySet(key, crypto.Server)
	if err != nil {
		t.Fatal(err)
	}
	client, serverSession := sessionSets(t, key, 1)
	f := &switchFixture{group: PrePinned(room, ""), now: time.Unix(1000, 0)}
	f.want(t, server, controlRecordAAD, frame(2, 3, "welcome"), "data")
	f.group.Adopt(client)
	for _, aad := range []string{dataRecordAAD, controlRecordAAD, testDatagramAAD} {
		f.want(t, server, aad, frame(2, 5, "forged"), "refused")
		f.want(t, serverSession, aad, frame(2, 5, "answer"), "data")
	}
}

// Two lanes can bring the first records under the session keys at once: both
// are taken.
func TestTheFirstSessionRecordsOfTwoLanesAreBothTaken(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	server, err := crypto.NewKeySet(key, crypto.Server)
	if err != nil {
		t.Fatal(err)
	}
	client, serverSession := sessionSets(t, key, 1)
	for range 20_000 {
		group := PrePinned(server, "")
		group.Offer(serverSession)
		start, failed := make(chan struct{}), make(chan error, 2)
		for _, aad := range []string{dataRecordAAD, controlRecordAAD} {
			record, err := client.Seal(frame(0, 5, ""), []byte(aad))
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				<-start
				_, _, err := group.open(nil, record, []byte(aad))
				failed <- err
			}()
		}
		close(start)
		for range 2 {
			if err := <-failed; err != nil {
				t.Fatalf("a record under the session keys was refused: %v", err)
			}
		}
	}
}

func TestTheGroupSealsUnderTheSessionFromTheClientsFirstRecord(t *testing.T) {
	f := newSwitchFixture(t)
	open := func(keys *crypto.KeySet) error {
		record, err := f.group.Seal(nil, []byte("x"), []byte(dataRecordAAD))
		if err != nil {
			return err
		}
		_, err = keys.Open(record, []byte(dataRecordAAD))
		return err
	}
	f.want(t, f.room, dataRecordAAD, frame(2, 3, "hello"), "data")
	if err := open(f.room); err != nil {
		t.Fatalf("before the switch the welcome is under the room key: %v", err)
	}
	f.want(t, f.session, dataRecordAAD, nil, "marker")
	if err := open(f.session); err != nil {
		t.Fatalf("after the switch: %v", err)
	}
}

func TestTheFirstOfferedSetARecordOpensUnderWins(t *testing.T) {
	f := newSwitchFixture(t)
	key := bytes.Repeat([]byte{7}, 32)
	var clients []*crypto.KeySet
	for seed := byte(2); seed < 2+maxOffered; seed++ {
		client, server := sessionSets(t, key, seed)
		clients = append(clients, client)
		if !f.group.Offer(server) {
			t.Fatal("offer refused")
		}
	}
	// The fixture's own was the oldest and has been dropped.
	f.want(t, f.session, dataRecordAAD, nil, "refused")
	f.want(t, clients[3], dataRecordAAD, nil, "marker")
	f.want(t, clients[4], controlRecordAAD, frame(2, 3, "x"), "refused")
	f.want(t, clients[3], controlRecordAAD, frame(2, 3, "x"), "data")
	if _, server := sessionSets(t, key, 99); f.group.Offer(server) {
		t.Fatal("a switched group took another offer")
	}
}

func TestOnlyTheClientThatLeftCanSaySo(t *testing.T) {
	f := newSwitchFixture(t)
	f.want(t, f.session, controlRecordAAD, nil, "marker")
	f.want(t, f.room, controlRecordAAD, farewell, "refused")
	other, _ := sessionSets(t, bytes.Repeat([]byte{7}, 32), 9)
	f.want(t, other, controlRecordAAD, farewell, "refused")
	if f.left != 0 {
		t.Fatal("somebody else ended the session")
	}
	f.want(t, f.session, controlRecordAAD, farewell, "left")
	f.want(t, f.session, controlRecordAAD, farewell, "left")
	if f.left != 1 {
		t.Fatalf("left handler ran %d times", f.left)
	}
}

// A client that was killed has no keys to say farewell under: it is believed
// once its session has been silent.
func TestASilentSessionIsGivenUpForAStreamOpenUnderTheRoomKey(t *testing.T) {
	f := newSwitchFixture(t)
	f.want(t, f.session, dataRecordAAD, nil, "marker")
	f.now = f.now.Add(returnQuiet - time.Second)
	f.want(t, f.room, dataRecordAAD, frame(0, 3, ""), "refused")
	f.now = f.now.Add(2 * time.Second)
	f.want(t, f.room, dataRecordAAD, frame(2, 3, "not a stream open"), "refused")
	if f.left != 0 {
		t.Fatal("given up too soon")
	}
	f.want(t, f.room, dataRecordAAD, frame(0, 3, ""), "back")
	if f.left != 1 {
		t.Fatalf("left handler ran %d times", f.left)
	}
}

// A new session's group is given the key of the one before it, when the ring
// still holds it.
func TestAGroupIsPairedAsTheOneBefore(t *testing.T) {
	f := newSwitchFixture(t)
	next := NewPinGroupFrom(f.group.src)
	if !next.PairAs(f.group) || next.KeyID() != "id" || next.Switched() {
		t.Fatal("not paired as the group before")
	}
	if NewPinGroupFrom(f.group.src).PairAs(NewPinGroupFrom(f.group.src)) {
		t.Fatal("paired as a group that never was")
	}
	other, err := crypto.NewKeySet(bytes.Repeat([]byte{8}, 32), crypto.Server)
	if err != nil {
		t.Fatal(err)
	}
	taken := NewPinGroupFrom(f.group.src)
	taken.pin(&crypto.SingleEntry(other, "other").Entries()[0])
	if taken.PairAs(f.group) || taken.KeyID() != "other" {
		t.Fatal("a group on another key was paired again")
	}
	f.group.src.Swap(crypto.SingleEntry(other, "other"))
	late := NewPinGroupFrom(f.group.src)
	if late.PairAs(f.group) || late.Pinned() != nil {
		t.Fatal("paired to a key the ring no longer holds")
	}
}

// The switch marker waits for a link that takes nothing just then: a client
// that has nothing else to send yet would otherwise leave its server on the
// room key.
func TestTheSwitchMarkerWaitsForTheLink(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	room, err := crypto.NewKeySet(key, crypto.Client)
	if err != nil {
		t.Fatal(err)
	}
	session, _ := sessionSets(t, key, 1)
	link := &gatedLink{sent: make(chan []byte, 1)}
	conn := New(link, room)
	defer func() { _ = conn.Close() }()
	conn.Group().Adopt(session)
	conn.Mark()
	time.Sleep(20 * time.Millisecond)
	link.open.Store(true)
	select {
	case <-link.sent:
	case <-time.After(5 * time.Second):
		t.Fatal("the marker was dropped")
	}
	if conn.SendStalled() {
		t.Fatal("the wait counts as a stalled link")
	}
}

type gatedLink struct {
	stubLink
	open atomic.Bool
	sent chan []byte
}

func (l *gatedLink) CanSend() bool { return l.open.Load() }

func (l *gatedLink) Send(data []byte) error {
	l.sent <- data
	return nil
}

func TestAFreshGroupKeepsThePinAlone(t *testing.T) {
	f := newSwitchFixture(t)
	f.want(t, f.session, dataRecordAAD, nil, "marker")
	next := f.group.Fresh()
	if next.Switched() || next.Pinned() == nil || next.KeyID() != "id" {
		t.Fatal("the fresh group does not hold the pin alone")
	}
}

// A switched pair costs what an unswitched one does: one trial per record,
// under the session keys.
func BenchmarkConnWriteReadSwitched12KiB(b *testing.B) {
	clientRoom, serverRoom := benchmarkKeyPair(b)
	sessions := make([]*crypto.KeySet, 2)
	for i, room := range []*crypto.KeySet{clientRoom, serverRoom} {
		keys, err := room.Session(make([]byte, 32), make([]byte, 32))
		if err != nil {
			b.Fatal(err)
		}
		sessions[i] = keys
	}
	clientLink := &synchronousTransport{}
	server := New(&synchronousTransport{}, serverRoom)
	server.Group().Adopt(sessions[1])
	clientLink.onSend = server.Push
	client := New(clientLink, clientRoom)
	client.Group().Adopt(sessions[0])
	payload := make([]byte, muxBenchmarkPayloadSize)
	readBuf := make([]byte, muxBenchmarkPayloadSize)

	b.ReportAllocs()
	b.SetBytes(muxBenchmarkPayloadSize)
	for range b.N {
		if _, err := client.Write(payload); err != nil {
			b.Fatalf("Write() error = %v", err)
		}
		if _, err := io.ReadFull(server, readBuf); err != nil {
			b.Fatalf("ReadFull() error = %v", err)
		}
	}
}
