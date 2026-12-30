package vkcalls

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
)

// placedSFU is the part of the SFU that a consumer's layout talks to, as it
// behaves live (2026-12-30): a consumer has so many places for cameras as it
// asked for when it joined. A stream takes one with the first entry that sets
// its tile and keeps it until an entry stops it; whether the participant is
// still in the conversation changes nothing. With no place left the entry is
// answered with code 1, "no available tracks". A stream asked for by its
// string key is named by a registry frame, with an id that only counts up,
// and an entry whose key is no number and no string is skipped.
//
// ai-generated: the whole file.
type placedSFU struct {
	t       *testing.T
	session *Session
	gen     *generation

	mu     sync.Mutex
	places int
	taken  map[string]bool
	ids    map[string]int
	names  map[int]string
	next   int
	// refused are the streams answered with "no available tracks".
	refused []string
	// queued frames go back to the engine when the test asks for them.
	registry [][]byte
	replies  [][]byte
	// lost are the reasons the engine gave the link up for.
	lost []string
}

func newPlacedSFU(t *testing.T, places int) *placedSFU {
	t.Helper()
	created, err := newSession(vkTeamsProfile, engine.Config{URL: "wss://signaling.invalid/ws"})
	if err != nil {
		t.Fatal(err)
	}
	s, ok := created.(*Session)
	if !ok {
		t.Fatalf("newSession returned %T", created)
	}
	sfu := &placedSFU{
		t: t, session: s, places: places,
		taken: map[string]bool{}, ids: map[string]int{}, names: map[int]string{},
	}
	sfu.gen = &generation{registry: Registry{}, done: make(chan struct{}), command: sfu}
	sfu.gen.lose = func(reason string) { sfu.lost = append(sfu.lost, reason) }
	return sfu
}

func (f *placedSFU) ReadyState() webrtc.DataChannelState { return webrtc.DataChannelStateOpen }

func (f *placedSFU) BufferedAmount() uint64 { return 0 }

// Send takes one update-display-layout command.
func (f *placedSFU) Send(frame []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := &mpReader{t: f.t, b: frame}
	if kind, version := r.number(), r.number(); kind != 0 || version != 0 {
		f.t.Fatalf("a command %d.%d on the layout's way", kind, version)
	}
	sequence := r.number()
	r.nothing()
	var failed []string
	named := map[string]int{}
	for range r.array() {
		blob := &mpReader{t: f.t, b: r.bin()}
		name, known := f.stream(blob)
		if !known {
			continue
		}
		if blob.number() == 1 {
			delete(f.taken, name)
			continue
		}
		if !f.taken[name] {
			if len(f.taken) == f.places {
				failed = append(failed, name)
				f.refused = append(f.refused, name)
				continue
			}
			f.taken[name] = true
		}
		if _, has := f.ids[name]; !has {
			f.ids[name], f.names[f.next] = f.next, name
			named[name] = f.next
			f.next++
		}
	}
	if len(named) > 0 {
		f.registry = append(f.registry, registryFrame(named))
	}
	f.replies = append(f.replies, layoutReply(sequence, failed))
	return nil
}

// stream reads an entry's key: a known id or a string.
func (f *placedSFU) stream(blob *mpReader) (string, bool) {
	if blob.b[blob.pos]&0xE0 == 0xA0 {
		return blob.str(), true
	}
	if head := blob.b[blob.pos]; head >= 0x80 && head != 0xD1 && head != 0xD2 {
		return "", false
	}
	name, known := f.names[blob.number()]
	return name, known
}

// answer hands the engine everything the SFU has said since the last time.
func (f *placedSFU) answer() {
	for {
		f.mu.Lock()
		registry, replies := f.registry, f.replies
		f.registry, f.replies = nil, nil
		f.mu.Unlock()
		if len(registry)+len(replies) == 0 {
			return
		}
		for _, frame := range registry {
			f.session.onServiceFrame(f.gen, frame)
		}
		for _, reply := range replies {
			f.session.onCommandReply(f.gen, reply)
		}
	}
}

func (f *placedSFU) join(id string) {
	f.session.onNotification(f.gen, participantNote("participant-joined", id))
}

func (f *placedSFU) hangUp(id string) {
	f.session.onNotification(f.gen, participantNote("hungup", id))
}

func (f *placedSFU) sees(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.taken[cameraKey(id)]
}

func (f *placedSFU) held() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.taken))
	for name := range f.taken {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func participantNote(kind, id string) notification {
	return notification{Notification: kind, ParticipantID: id}
}

// mpCount writes a number the way the SFU does, in its shortest unsigned form.
func mpCount(out []byte, n int) []byte {
	switch {
	case n < 0x80:
		return append(out, byte(n)) //nolint:gosec // bounded above
	case n <= 0xFF:
		return append(out, 0xCC, byte(n))
	default:
		return binary.BigEndian.AppendUint16(append(out, 0xCD), uint16(n)) //nolint:gosec // the tests count to hundreds
	}
}

// registryFrame is a kind-1 notification naming streams by id.
func registryFrame(named map[string]int) []byte {
	out := []byte{registryKind, 0xDE}
	out = binary.BigEndian.AppendUint16(out, uint16(len(named))) //nolint:gosec // a few streams at a time
	for name, id := range named {
		out = mpCount(append(out, mpStr(name)...), id)
	}
	return out
}

// layoutReply is the SFU's answer to a layout: the command's kind, two
// zeroes, its number, and an entry of key and code for each stream refused.
func layoutReply(sequence int, failed []string) []byte {
	out := append(mpCount([]byte{0, 0, 0}, sequence), 0xDC)
	out = binary.BigEndian.AppendUint16(out, uint16(len(failed))) //nolint:gosec // a few streams at a time
	for _, name := range failed {
		blob := append(mpStr(name), 0x01)
		out = append(append(out, 0xC4, byte(len(blob))), blob...) //nolint:gosec // a key and a code
	}
	return out
}

// mpReader reads the engine's MessagePack.
type mpReader struct {
	t   *testing.T
	b   []byte
	pos int
}

func (r *mpReader) take(n int) []byte {
	r.t.Helper()
	if r.pos+n > len(r.b) {
		r.t.Fatalf("a frame cut short at %d: % x", r.pos, r.b)
	}
	r.pos += n
	return r.b[r.pos-n : r.pos]
}

func (r *mpReader) number() int {
	r.t.Helper()
	switch head := r.take(1)[0]; {
	case head < 0x80:
		return int(head)
	case head == 0xD1:
		return int(int16(binary.BigEndian.Uint16(r.take(2)))) //nolint:gosec // two's complement by design
	case head == 0xD2:
		return int(int32(binary.BigEndian.Uint32(r.take(4)))) //nolint:gosec // two's complement by design
	default:
		r.t.Fatalf("no number at %d: % x", r.pos-1, r.b)
		return 0
	}
}

func (r *mpReader) nothing() {
	r.t.Helper()
	if !bytes.Equal(r.take(1), []byte{0xC0}) {
		r.t.Fatalf("no nil at %d: % x", r.pos-1, r.b)
	}
}

func (r *mpReader) array() int {
	r.t.Helper()
	head := r.take(1)[0]
	if head == 0xDC {
		return int(binary.BigEndian.Uint16(r.take(2)))
	}
	return int(head & 0x0F)
}

func (r *mpReader) bin() []byte {
	r.t.Helper()
	head := r.take(2)
	return r.take(int(head[1]))
}

func (r *mpReader) str() string {
	r.t.Helper()
	return string(r.take(int(r.take(1)[0] & 0x1F)))
}

// TestAServerSeesEveryVisitorOfALongCall: a server sits in one conversation
// for weeks while visitors come and go, never more than a few at once. Live
// on 2026-12-30 one stopped seeing newcomers after the 36th: every visitor
// had kept a place, and there are 36.
func TestAServerSeesEveryVisitorOfALongCall(t *testing.T) {
	sfu := newPlacedSFU(t, consumerPlaces)
	const visitors, atOnce = 400, 9
	inside := make([]string, 0, visitors)
	for i := range visitors {
		id := fmt.Sprintf("1125900%06d", i)
		sfu.join(id)
		sfu.answer()
		if !sfu.sees(id) {
			t.Fatalf("visitor %d is not seen: %d places taken, %d inside", i+1, len(sfu.held()), len(inside))
		}
		inside = append(inside, id)
		if len(inside) == atOnce {
			for _, gone := range inside {
				sfu.hangUp(gone)
			}
			inside = nil
			sfu.answer()
		}
	}
	if held := sfu.held(); len(held) != len(inside) {
		t.Fatalf("%d places are held for %d visitors", len(held), len(inside))
	}
}

// TestAStreamNamedAfterItsPublisherLeftTakesNoPlace: the SFU can name a
// camera after the hang-up of its participant was read. The late name asks
// for nothing.
func TestAStreamNamedAfterItsPublisherLeftTakesNoPlace(t *testing.T) {
	sfu := newPlacedSFU(t, consumerPlaces)
	sfu.join("1")
	sfu.join("2")
	sfu.hangUp("1")
	sfu.hangUp("2")
	sfu.answer()
	if held := sfu.held(); len(held) != 0 {
		t.Fatalf("held for ones who left: %s", strings.Join(held, ","))
	}
	// A hang-up is remembered for a while, not for the life of the connection.
	sfu.gen.left["1"] = time.Now().Add(-2 * leftMemory)
	sfu.join("3")
	sfu.hangUp("3")
	if _, kept := sfu.gen.left["1"]; kept || len(sfu.gen.left) != 2 {
		t.Fatalf("remembered: %v", sfu.gen.left)
	}
	// The same participant back in the conversation is seen again.
	sfu.join("1")
	sfu.answer()
	if !sfu.sees("1") {
		t.Fatal("one who came back is not seen")
	}
	if _, gone := sfu.gen.left["1"]; gone {
		t.Fatal("one who came back still counts as gone")
	}
}

// TestTheNextPlaceGoesToWhoeverWaits: with every place taken by people who are
// there, a newcomer waits for the first who leaves, not for the next to come.
func TestTheNextPlaceGoesToWhoeverWaits(t *testing.T) {
	sfu := newPlacedSFU(t, consumerPlaces)
	sfu.gen.since = time.Now().Add(-time.Hour)
	for i := range consumerPlaces {
		sfu.join(strconv.Itoa(100 + i))
	}
	sfu.join("999")
	sfu.answer()
	if sfu.sees("999") {
		t.Fatal("a full conversation had one more place")
	}
	sfu.hangUp("110")
	sfu.answer()
	if !sfu.sees("999") {
		t.Fatal("the place given back is not asked for")
	}
	if len(sfu.lost) != 0 {
		t.Fatalf("a full conversation was given up: %v", sfu.lost)
	}
}

// TestAnAnswerFromBeforeTheLastHangUpEndsNothing: people leave together, and
// all of it is read before the answers to the layouts sent in between. Each of
// those refuses somebody, and by then fewer are inside than there are places,
// with nothing wrong: the places had been given back.
func TestAnAnswerFromBeforeTheLastHangUpEndsNothing(t *testing.T) {
	sfu := newPlacedSFU(t, consumerPlaces)
	sfu.gen.since = time.Now().Add(-time.Hour)
	const inside, gone = consumerPlaces + 4, 6
	for i := range inside {
		sfu.join(strconv.Itoa(100 + i))
		sfu.answer()
	}
	if len(sfu.refused) == 0 {
		t.Fatal("the conversation was never full")
	}
	for i := range gone {
		sfu.hangUp(strconv.Itoa(100 + i))
	}
	sfu.answer()
	if len(sfu.lost) != 0 {
		t.Fatalf("a conversation that emptied was given up: %v", sfu.lost)
	}
	for i := gone; i < inside; i++ {
		if !sfu.sees(strconv.Itoa(100 + i)) {
			t.Fatalf("%d is inside and not seen", 100+i)
		}
	}
	// The answer to a stop is no refusal either, whatever the SFU says in it.
	last := strconv.Itoa(100 + gone)
	sfu.hangUp(last)
	sfu.session.onCommandReply(sfu.gen, layoutReply(sfu.gen.commandSeq, []string{cameraKey(last)}))
	if len(sfu.lost) != 0 {
		t.Fatalf("the answer to a stop was taken for a refusal: %v", sfu.lost)
	}
}

// TestWhoLeftWhileTheServerConnectedIsNotInside: the list of who is inside
// comes with the join, and the connect goes on for seconds after it. Whoever
// leaves in the meantime tells it once, among many other notices. A server
// that missed it would keep a place for one who is gone, for as long as its
// connection lasts: the SFU grants that, too (live 2026-12-30).
func TestWhoLeftWhileTheServerConnectedIsNotInside(t *testing.T) {
	told := make(chan struct{})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		tell := func(frame map[string]any) {
			frame["type"] = "notification"
			_ = conn.WriteJSON(frame)
		}
		tell(map[string]any{"notification": noteConnection, "conversation": map[string]any{
			"topology": topologyServer, "participants": []any{
				map[string]any{"id": 100, "state": "ACCEPTED"},
				map[string]any{"id": 101, "state": "ACCEPTED"},
			},
		}})
		// Before the offer, and after it while nobody reads.
		tell(map[string]any{"notification": noteHungup, "participantId": 101})
		tell(map[string]any{"notification": noteProducer, "description": "an offer"})
		for i := range 40 {
			id := 200 + i
			tell(map[string]any{"notification": "registered-peer", "participantId": id})
			tell(map[string]any{"notification": noteJoined, "participantId": id})
			tell(map[string]any{"notification": noteMedia, "participantId": id})
			tell(map[string]any{"notification": noteHungup, "participantId": id})
		}
		tell(map[string]any{"notification": noteJoined, "participantId": 102})
		close(told)
	}))
	defer server.Close()

	sfu := newPlacedSFU(t, consumerPlaces)
	signal, err := dialSignaling(context.Background(), "ws"+server.URL[4:]+"?token=t&userId=42", vkTeamsProfile, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer signal.shutdown()
	connection, err := signal.awaitJoin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if offer := waitOffer(context.Background(), signal); offer.Description == "" {
		t.Fatal("no offer")
	}
	<-told
	sfu.gen.signal = signal
	go sfu.session.run(sfu.gen, connection)

	inside := func() string {
		sfu.gen.registryMu.Lock()
		defer sfu.gen.registryMu.Unlock()
		ids := sfu.gen.participantList()
		sort.Strings(ids)
		return strings.Join(ids, ",")
	}
	for deadline := time.Now().Add(5 * time.Second); inside() != "100,102"; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("inside: %s, want 100,102", inside())
		}
	}
}

// TestPlacesHeldForNobodyEndTheLink: a refused place with fewer people inside
// than there are places means some are held for nobody. No newcomer would be
// heard again, so the link is lost and a rejoin gets every place anew. A
// connection that has just come up is left alone.
func TestPlacesHeldForNobodyEndTheLink(t *testing.T) {
	sfu := newPlacedSFU(t, consumerPlaces)
	for i := range consumerPlaces {
		sfu.taken["u"+strconv.Itoa(100+i)+":sCAMERA"] = true
	}
	sfu.gen.since = time.Now()
	sfu.join("999")
	sfu.answer()
	if len(sfu.lost) != 0 {
		t.Fatalf("a new connection was given up: %v", sfu.lost)
	}
	sfu.gen.since = time.Now().Add(-time.Hour)
	sfu.join("998")
	sfu.answer()
	if len(sfu.lost) == 0 || sfu.lost[0] != reasonNoPlaces {
		t.Fatalf("a server that can hear nobody new stays: %v", sfu.lost)
	}
}

// TestRefusedPlaces reads answers as the SFU sent them live (2026-12-30, the
// participants' ids replaced).
func TestRefusedPlaces(t *testing.T) {
	refusal := func(key string) string { return fmt.Sprintf("c4%02x%02x%x01", len(key)+2, 0xA0|len(key), key) }
	cases := []struct {
		name, frame    string
		sequence, want int
	}{
		{"nobody refused", "0000003f90", 0x3F, 0},
		{"one, by its key", "0000005291" + refusal("u112590000000001:sCAMERA"), 0x52, 1},
		{"two by their ids, and a sequence past a fixint", "000000ccd892c4027e01c4027f01", 0xD8, 2},
		{"a long connection's sequence", "000000ce000186a091c4027e01", 100_000, 1},
		{"another code", "0000005291c4020502", 0x52, 0},
		{"the answer to a report", "010000cccd00", 0, 0},
		{"cut short", "0000005292c4027e01c4", 0x52, 1},
		{"empty", "", 0, 0},
	}
	for _, tc := range cases {
		raw, err := hex.DecodeString(tc.frame)
		if err != nil {
			t.Fatal(err)
		}
		if sequence, got := refusedPlaces(raw); sequence != tc.sequence || got != tc.want {
			t.Errorf("%s: %d refused in the answer to %d, want %d and %d", tc.name, got, sequence, tc.want, tc.sequence)
		}
	}
}
