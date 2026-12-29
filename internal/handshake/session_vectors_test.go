package handshake

// The vectors of a session's key agreement, which another implementation
// replays: testdata/v3_session.json. This package writes them
// (go test ./internal/handshake -run SessionVectors -update-vectors) and
// holds itself to them. Every input is fixed; nothing here is a secret of
// anybody's.

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"

	"github.com/openlibrecommunity/olcrtc/internal/crypto"
	"github.com/openlibrecommunity/olcrtc/internal/framing"
)

var updateVectors = flag.Bool("update-vectors", false, "rewrite testdata/v3_session.json")

const vectorsPath = "testdata/v3_session.json"

type vectorRecord struct {
	Direction string `json:"direction"` // client-to-server or server-to-client
	What      string `json:"what"`
	AAD       string `json:"aad"`
	Prefix    string `json:"prefix"`
	Counter   uint64 `json:"counter"`
	Plaintext string `json:"plaintext"`
	Record    string `json:"record"`
}

// vectorCase is a welcome a client that sent Hello reads. Verdict is
// "session" (taken, with session keys), "room-key" (taken, without) or
// "passed-over" (not this hello's server: the wait goes on).
type vectorCase struct {
	Name    string `json:"name"`
	Pinned  bool   `json:"pinned"`
	Welcome string `json:"welcome"`
	Verdict string `json:"verdict"`
}

type sessionVectors struct {
	RoomKey        string `json:"room_key"`
	IdentitySeed   string `json:"identity_seed"`
	ServerKey      string `json:"server_key"`
	DeviceID       string `json:"device_id"`
	SessionID      string `json:"session_id"`
	PeerID         string `json:"peer_id"`
	Challenge      string `json:"challenge"`
	ClientPrivate  string `json:"client_private"`
	ClientShare    string `json:"client_share"`
	ServerPrivate  string `json:"server_private"`
	ServerShare    string `json:"server_share"`
	Shared         string `json:"shared"`
	Transcript     string `json:"transcript"`
	Salt           string `json:"salt"`
	Proof          string `json:"proof"`
	ClientToServer string `json:"client_to_server_key"`
	ServerToClient string `json:"server_to_client_key"`
	Hello          string `json:"hello"`
	Welcome        string `json:"welcome"`
	// ZeroShareHello is answered with ZeroShareReject.
	ZeroShareHello  string         `json:"zero_share_hello"`
	ZeroShareReject string         `json:"zero_share_reject"`
	Records         []vectorRecord `json:"records"`
	Cases           []vectorCase   `json:"cases"`
}

func fill(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func marshal(t *testing.T, v any) string {
	t.Helper()
	out, err := json.Marshal(v)
	must(t, err)
	return string(out)
}

func expand(t *testing.T, ikm, salt []byte, label string) []byte {
	t.Helper()
	key := make([]byte, 32)
	_, err := io.ReadFull(hkdf.New(sha256.New, ikm, salt, []byte(label)), key)
	must(t, err)
	return key
}

// sealVector writes a record out by hand, so the vectors do not rest on the
// key set they are there to check.
func sealVector(t *testing.T, key []byte, direction, what, aad string, plaintext []byte, counter uint64) vectorRecord {
	t.Helper()
	aead, err := chacha20poly1305.NewX(key)
	must(t, err)
	prefix := fill(0x50+byte(counter&0x0f), 16)
	number := binary.BigEndian.AppendUint64(nil, counter)
	record := append(append([]byte("OLC2"), number...), prefix...)
	record = aead.Seal(record, append(append([]byte(nil), prefix...), number...), plaintext, []byte(aad))
	return vectorRecord{
		Direction: direction, What: what, AAD: aad, Prefix: hex.EncodeToString(prefix), Counter: counter,
		Plaintext: hex.EncodeToString(plaintext), Record: hex.EncodeToString(record),
	}
}

type fixedOffer struct {
	offer    Offer
	identity ed25519.PrivateKey
	server   *ecdh.PrivateKey
}

func fixed(t *testing.T) fixedOffer {
	t.Helper()
	client, err := ecdh.X25519().NewPrivateKey(fill(0x11, 32))
	must(t, err)
	server, err := ecdh.X25519().NewPrivateKey(fill(0x22, 32))
	must(t, err)
	f := fixedOffer{
		offer: Offer{
			DeviceID:  "device-0001",
			challenge: "000102030405060708090a0b0c0d0e0f",
			private:   client,
		},
		identity: ed25519.NewKeyFromSeed(fill(0x33, 32)),
		server:   server,
	}
	_, err = f.offer.encode()
	must(t, err)
	return f
}

func buildVectors(t *testing.T) sessionVectors {
	t.Helper()
	f := fixed(t)
	roomKey := fill(0x44, 32)
	var hello Hello
	must(t, json.Unmarshal(f.offer.hello, &hello))
	welcome := Welcome{
		Version: ProtoVersion, Type: TypeWelcome, SessionID: "session-0001", PeerID: "peer-0001",
		Challenge: hello.Challenge,
	}
	var share Share
	terms := Terms{Identity: f.identity, Agree: func(s *Share) bool {
		share = Share{Shared: bytes.Clone(s.Shared), Salt: bytes.Clone(s.Salt)}
		return true
	}}
	must(t, terms.answerShare(f.server, f.offer.hello, hello.Eph, &welcome))
	signed := transcript(f.offer.hello, f.server.PublicKey().Bytes(), welcome.SessionID, welcome.PeerID)
	ikm := append(bytes.Clone(share.Shared), roomKey...)
	c2s := expand(t, ikm, share.Salt, "olcrtc v3 session client-to-server")
	s2c := expand(t, ikm, share.Salt, "olcrtc v3 session server-to-client")

	zero := hello
	zero.Eph = strings.Repeat("0", 64)
	var reply bytes.Buffer
	var wire bytes.Buffer
	must(t, writeFrame(&wire, zero))
	_, _, acceptErr := Accept(struct {
		io.Reader
		io.Writer
	}{&wire, &reply}, func(string, map[string]any) (string, error) { return welcome.SessionID, nil }, terms)
	if !errors.Is(acceptErr, ErrKeyShare) {
		t.Fatalf("a zero share = %v, want ErrKeyShare", acceptErr)
	}
	reject, err := readFrame(&reply)
	must(t, err)

	const control = "olcrtc/muxconn/v2/control"
	smuxSYN := []byte{2, 0, 0, 0, 3, 0, 0, 0}
	return sessionVectors{
		RoomKey:        hex.EncodeToString(roomKey),
		IdentitySeed:   hex.EncodeToString(f.identity.Seed()),
		ServerKey:      crypto.PublicHex(f.identity),
		DeviceID:       hello.DeviceID,
		SessionID:      welcome.SessionID,
		PeerID:         welcome.PeerID,
		Challenge:      hello.Challenge,
		ClientPrivate:  hex.EncodeToString(f.offer.private.Bytes()),
		ClientShare:    hello.Eph,
		ServerPrivate:  hex.EncodeToString(f.server.Bytes()),
		ServerShare:    welcome.Eph,
		Shared:         hex.EncodeToString(share.Shared),
		Transcript:     hex.EncodeToString(signed),
		Salt:           hex.EncodeToString(share.Salt),
		Proof:          welcome.Proof,
		ClientToServer: hex.EncodeToString(c2s),
		ServerToClient: hex.EncodeToString(s2c),
		Hello:          string(f.offer.hello),
		Welcome:        marshal(t, welcome),

		ZeroShareHello:  marshal(t, zero),
		ZeroShareReject: string(reject),
		Records: []vectorRecord{
			sealVector(t, c2s, "client-to-server", "switch marker", control, nil, 1),
			sealVector(t, s2c, "server-to-client", "switch marker", control, nil, 1),
			sealVector(t, c2s, "client-to-server", "data", "olcrtc/muxconn/v2/data", smuxSYN, 2),
			sealVector(t, s2c, "server-to-client", "data", "olcrtc/muxconn/v2/data", smuxSYN, 2),
			sealVector(t, c2s, "client-to-server", "farewell", control, []byte{0}, 3),
		},
		Cases: cases(t, f, welcome),
	}
}

func cases(t *testing.T, f fixedOffer, good Welcome) []vectorCase {
	t.Helper()
	change := func(edit func(*Welcome)) string {
		w := good
		edit(&w)
		return marshal(t, w)
	}
	flip := func(text string) string {
		if strings.HasPrefix(text, "0") {
			return "1" + text[1:]
		}
		return "0" + text[1:]
	}
	other := ed25519.NewKeyFromSeed(fill(0x55, 32))
	serverShare, err := hex.DecodeString(good.Eph)
	must(t, err)
	sign := func(hello string) func(*Welcome) {
		return func(w *Welcome) {
			signed := transcript([]byte(hello), serverShare, good.SessionID, good.PeerID)
			w.Proof = hex.EncodeToString(ed25519.Sign(f.identity, signed))
		}
	}
	hello := string(f.offer.hello)
	spaced := strings.Replace(hello, `"version":3`, `"version": 3`, 1)
	claimed := strings.TrimSuffix(hello, "}") + `,"claims":{"plan":"other"}}`
	if spaced == hello {
		t.Fatal("the hello did not change")
	}

	welcomes := []struct{ name, welcome, pinned, unpinned string }{
		{"the server's", marshal(t, good), "session", "session"},
		{"no proof", change(func(w *Welcome) { w.Proof = "" }), "passed-over", "session"},
		{"wrong proof", change(func(w *Welcome) { w.Proof = flip(w.Proof) }), "passed-over", "session"},
		{"another identity", change(func(w *Welcome) {
			signed := transcript(f.offer.hello, serverShare, w.SessionID, w.PeerID)
			w.Proof = hex.EncodeToString(ed25519.Sign(other, signed))
		}), "passed-over", "session"},
		{"proof for a hello with other claims", change(sign(claimed)), "passed-over", "session"},
		{"proof for a hello of other bytes", change(sign(spaced)), "passed-over", "session"},
		{"session and peer id swapped", change(func(w *Welcome) {
			w.SessionID, w.PeerID = w.PeerID, w.SessionID
		}), "passed-over", "session"},
		{"another server share", change(func(w *Welcome) {
			w.Eph = hex.EncodeToString(f.offer.private.PublicKey().Bytes())
		}), "passed-over", "session"},
		{"zero server share", change(func(w *Welcome) { w.Eph = strings.Repeat("0", 64) }),
			"passed-over", "passed-over"},
		{"short server share", change(func(w *Welcome) { w.Eph = "00" }), "passed-over", "passed-over"},
		{"a server of an earlier release", change(func(w *Welcome) { w.Eph, w.Proof = "", "" }),
			"passed-over", "room-key"},
	}
	out := make([]vectorCase, 0, 2*len(welcomes))
	for _, w := range welcomes {
		out = append(out,
			vectorCase{Name: w.name, Pinned: true, Welcome: w.welcome, Verdict: w.pinned},
			vectorCase{Name: w.name, Pinned: false, Welcome: w.welcome, Verdict: w.unpinned})
	}
	return out
}

func TestSessionVectors(t *testing.T) {
	built := buildVectors(t)
	out, err := json.MarshalIndent(built, "", "  ")
	must(t, err)
	out = append(out, '\n')
	if *updateVectors {
		must(t, os.WriteFile(vectorsPath, out, 0o600))
	}
	committed, err := os.ReadFile(vectorsPath)
	must(t, err)
	if !bytes.Equal(committed, out) {
		t.Fatalf("%s is not what this package writes", vectorsPath)
	}
}

// The verdicts of the vectors are what Dial does, and the session's records
// open under the keys crypto derives.
func TestSessionVectorsReplayed(t *testing.T) {
	v := buildVectors(t)
	f := fixed(t)
	serverKey, err := crypto.ParseServerKey(v.ServerKey)
	must(t, err)
	for _, c := range v.Cases {
		offer := f.offer
		if c.Pinned {
			offer.ServerKey = serverKey
		}
		answer, matched, parseErr := parseWelcome([]byte(c.Welcome), &offer)
		verdict := "passed-over"
		if matched && parseErr == nil {
			verdict = "room-key"
			if answer.Share != nil {
				verdict = "session"
			}
		}
		if verdict != c.Verdict {
			t.Errorf("%s (pinned %v): %s (%v), want %s", c.Name, c.Pinned, verdict, parseErr, c.Verdict)
		}
		if c.Pinned && verdict == "passed-over" && !errors.Is(parseErr, ErrServerUnproven) {
			t.Errorf("%s (pinned): error %v does not say the server did not prove itself", c.Name, parseErr)
		}
	}

	roomKey, err := hex.DecodeString(v.RoomKey)
	must(t, err)
	offer := f.offer
	offer.ServerKey = serverKey
	answer, _, err := parseWelcome([]byte(v.Welcome), &offer)
	must(t, err)
	for _, role := range []crypto.Role{crypto.Client, crypto.Server} {
		room, err := crypto.NewKeySet(roomKey, role)
		must(t, err)
		session, err := room.Session(answer.Share.Shared, answer.Share.Salt)
		must(t, err)
		for _, record := range v.Records {
			if (record.Direction == "client-to-server") != (role == crypto.Server) {
				continue
			}
			raw, err := hex.DecodeString(record.Record)
			must(t, err)
			plaintext, err := session.Open(raw, []byte(record.AAD))
			must(t, err)
			if hex.EncodeToString(plaintext) != record.Plaintext {
				t.Fatalf("%s %s = %x", record.Direction, record.What, plaintext)
			}
			if _, err := room.Open(raw, []byte(record.AAD)); !errors.Is(err, crypto.ErrAuthentication) {
				t.Fatalf("the room key opens a session record: %v", err)
			}
		}
	}
}

// A pinned client passes over every welcome and rejection that proves
// nothing and takes the one that does, on the stream they all came on.
func TestDialPassesOverWhatProvesNothing(t *testing.T) {
	v := buildVectors(t)
	f := fixed(t)
	serverKey, err := crypto.ParseServerKey(v.ServerKey)
	must(t, err)
	var replies, sent bytes.Buffer
	must(t, writeFrame(&replies, Reject{
		Version: ProtoVersion, Type: TypeReject, Reason: "go away", Challenge: v.Challenge,
	}))
	for _, c := range v.Cases {
		if c.Pinned && c.Verdict == "passed-over" {
			must(t, writeFrame(&replies, json.RawMessage(c.Welcome)))
		}
	}
	unproven := bytes.Clone(replies.Bytes())
	must(t, writeFrame(&replies, json.RawMessage(v.Welcome)))
	rw := func(r io.Reader) io.ReadWriter {
		return struct {
			io.Reader
			io.Writer
		}{r, &sent}
	}
	offer := f.offer
	offer.ServerKey = serverKey
	answer, err := Dial(rw(&replies), offer)
	must(t, err)
	if answer.SessionID != v.SessionID || answer.Share == nil {
		t.Fatalf("answer = %+v", answer)
	}
	_, err = Dial(rw(bytes.NewReader(unproven)), offer)
	if !errors.Is(err, ErrServerUnproven) {
		t.Fatalf("with no proven welcome the error is %v", err)
	}
}

// Two ends over one stream agree on one secret.
func TestDialAndAcceptAgree(t *testing.T) {
	cConn, sConn := pair(t)
	identity := ed25519.NewKeyFromSeed(fill(0x33, 32))
	public, ok := identity.Public().(ed25519.PublicKey)
	if !ok {
		t.Fatal("no public key")
	}
	served := make(chan Share, 1)
	go func() {
		_, _, _ = Accept(sConn, func(string, map[string]any) (string, error) { return "s", nil }, Terms{
			PeerID: "p", Identity: identity, Agree: func(s *Share) bool {
				served <- Share{Shared: bytes.Clone(s.Shared), Salt: bytes.Clone(s.Salt)}
				return true
			},
		})
	}()
	answer, err := Dial(cConn, Offer{DeviceID: "d", ServerKey: public})
	must(t, err)
	server := <-served
	if !bytes.Equal(answer.Share.Shared, server.Shared) || !bytes.Equal(answer.Share.Salt, server.Salt) {
		t.Fatal("the two ends derive from different material")
	}
}

// onTheWay is a client's end whose hello edit may change before Accept, on
// the far side, reads it.
type onTheWay struct {
	bytes.Buffer // what the server answered

	t     *testing.T
	edit  func(*Hello)
	terms Terms
}

func (w *onTheWay) Write(frame []byte) (int, error) {
	raw, err := readFrame(bytes.NewReader(frame))
	must(w.t, err)
	if w.edit != nil {
		var h Hello
		must(w.t, json.Unmarshal(raw, &h))
		w.edit(&h)
		raw = []byte(marshal(w.t, h))
	}
	var hello bytes.Buffer
	must(w.t, framing.WriteBytes(&hello, raw, MaxMessageSize))
	_, _, err = Accept(struct {
		io.Reader
		io.Writer
	}{&hello, &w.Buffer}, func(string, map[string]any) (string, error) { return "s", nil }, w.terms)
	must(w.t, err)
	return len(frame), nil
}

// The proof is over the whole hello as the server read it: one that somebody
// changed on the way is not this client's.
func TestAProofIsForTheHelloAsItWasSent(t *testing.T) {
	identity := ed25519.NewKeyFromSeed(fill(0x33, 32))
	public, _ := identity.Public().(ed25519.PublicKey)
	for name, edit := range map[string]func(*Hello){
		"claims":          func(h *Hello) { h.Claims = map[string]any{"plan": "other"} },
		"no claims":       func(h *Hello) { h.Claims = nil },
		"device":          func(h *Hello) { h.DeviceID = "other" },
		"nothing changed": nil,
	} {
		t.Run(name, func(t *testing.T) {
			way := &onTheWay{t: t, edit: edit, terms: Terms{Identity: identity, Agree: func(*Share) bool { return true }}}
			answer, err := Dial(way, Offer{
				DeviceID: "d", Claims: map[string]any{"plan": "mine"}, ServerKey: public,
			})
			if edit == nil {
				must(t, err)
				return
			}
			if !errors.Is(err, ErrServerUnproven) {
				t.Fatalf("Dial() = %+v, %v", answer, err)
			}
		})
	}
}

// Text that JSON does not carry as it is, here a device ID that is not UTF-8,
// reads differently at the two ends. They agree all the same.
func TestTheTwoEndsAgreeOnTheBytesOfTheHello(t *testing.T) {
	identity := ed25519.NewKeyFromSeed(fill(0x33, 32))
	public, _ := identity.Public().(ed25519.PublicKey)
	var salt []byte
	way := &onTheWay{t: t, terms: Terms{Identity: identity, Agree: func(s *Share) bool {
		salt = bytes.Clone(s.Salt)
		return true
	}}}
	answer, err := Dial(way, Offer{DeviceID: "phone \xff\xfe", ServerKey: public})
	must(t, err)
	if !bytes.Equal(answer.Share.Salt, salt) {
		t.Fatal("the two ends derive from different material")
	}
}

// With a pinned server nothing on the stream but its proven welcome is an
// answer: not a broken message, nor one of another kind.
func TestDialPassesOverWhatIsNoAnswer(t *testing.T) {
	v := buildVectors(t)
	f := fixed(t)
	serverKey, err := crypto.ParseServerKey(v.ServerKey)
	must(t, err)
	offer := f.offer
	offer.ServerKey = serverKey
	for _, body := range []string{
		`{"ve`,
		`{"type":7}`,
		`{"version":3,"type":"CLIENT_HELLO","challenge":"` + v.Challenge + `"}`,
		`{"version":3,"type":"SOMETHING","challenge":"` + v.Challenge + `"}`,
		`{"version":3,"type":"SERVER_WELCOME","session_id":7,"challenge":"` + v.Challenge + `"}`,
	} {
		var replies bytes.Buffer
		must(t, writeFrame(&replies, json.RawMessage(v.Welcome)))
		var first bytes.Buffer
		must(t, framing.WriteBytes(&first, []byte(body), MaxMessageSize))
		answer, err := Dial(struct {
			io.Reader
			io.Writer
		}{io.MultiReader(&first, &replies), io.Discard}, offer)
		if err != nil || answer.SessionID != v.SessionID {
			t.Errorf("after %s: %+v, %v", body, answer, err)
		}
	}
}
