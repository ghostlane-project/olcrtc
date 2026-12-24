package lkdata

import (
	"bytes"
	"errors"
	"log"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// ai-generated: the whole file (the lanes a second engine rides).

var (
	errClosed    = errors.New("closed")
	errNoChannel = errors.New("no channel")
	errEnded     = errors.New("ended")
)

// rig is the lanes of one plane whose reliable lane runs over a loopback
// pair, with what it sent and what it delivered.
type rig struct {
	lanes    *Lanes
	plane    *Plane
	sent     chan *livekit.DataPacket
	peers    []string
	departed []string
}

func newRig(t *testing.T, cfg Config) *rig {
	t.Helper()
	r := &rig{lanes: &Lanes{}, sent: make(chan *livekit.DataPacket, 16)}
	cfg.ErrClosed, cfg.ErrNoChannel, cfg.ErrEnded = errClosed, errNoChannel, errEnded
	cfg.OnPeerData = func(peer string, _ []byte) { r.peers = append(r.peers, peer) }
	cfg.OnDepart = func(key string) { r.departed = append(r.departed, key) }
	r.lanes.Init(cfg, func() *Plane { return r.plane }, func() bool { return false })
	r.plane = r.lanes.NewPlane()
	r.wire(t)
	return r
}

// wire connects the plane's reliable publisher channel to a far end that
// reports every packet.
func (r *rig) wire(t *testing.T) {
	t.Helper()
	// Loopback alone: a build box may refuse UDP between its other addresses.
	settings := webrtc.SettingEngine{}
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIPFilter(net.IP.IsLoopback)
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	connection := func() *webrtc.PeerConnection {
		pc, err := api.NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		return pc
	}
	near, far := connection(), connection()
	far.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			packet := &livekit.DataPacket{}
			if proto.Unmarshal(msg.Data, packet) == nil {
				r.sent <- packet
			}
		})
	})
	dc, err := near.CreateDataChannel(LabelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	open := make(chan struct{})
	dc.OnOpen(func() { close(open) })
	r.lanes.Wire(r.plane, true, true, dc)
	signal(t, near, far)
	select {
	case <-open:
	case <-time.After(10 * time.Second):
		t.Fatal("the loopback channel did not open")
	}
}

// signal runs one offer and answer between two local peer connections.
func signal(t *testing.T, offerer, answerer *webrtc.PeerConnection) {
	t.Helper()
	describe := func(pc *webrtc.PeerConnection, desc webrtc.SessionDescription, err error) webrtc.SessionDescription {
		if err != nil {
			t.Fatal(err)
		}
		gathered := webrtc.GatheringCompletePromise(pc)
		if err := pc.SetLocalDescription(desc); err != nil {
			t.Fatal(err)
		}
		<-gathered
		return *pc.LocalDescription()
	}
	offer, err := offerer.CreateOffer(nil)
	local := describe(offerer, offer, err)
	if bad := answerer.SetRemoteDescription(local); bad != nil {
		t.Fatal(bad)
	}
	answer, err := answerer.CreateAnswer(nil)
	local = describe(answerer, answer, err)
	if bad := offerer.SetRemoteDescription(local); bad != nil {
		t.Fatal(bad)
	}
}

// addressedTo sends one payload to peer and returns where the packet went.
func (r *rig) addressedTo(t *testing.T, peer string) []string {
	t.Helper()
	if err := r.lanes.SendTo(peer, []byte("hi")); err != nil {
		t.Fatalf("SendTo(%q) = %v", peer, err)
	}
	packet := r.next(t)
	user := packet.GetUser().GetDestinationIdentities() //nolint:staticcheck // 1.5.3 wire
	if !slices.Equal(user, packet.GetDestinationIdentities()) {
		t.Fatalf("the packet names %v and its user packet %v", packet.GetDestinationIdentities(), user)
	}
	return packet.GetDestinationIdentities()
}

func (r *rig) next(t *testing.T) *livekit.DataPacket {
	t.Helper()
	select {
	case packet := <-r.sent:
		return packet
	case <-time.After(10 * time.Second):
		t.Fatal("no packet arrived")
		return nil
	}
}

// receive hands the plane one packet stamped with sid and identity.
func (r *rig) receive(t *testing.T, sid, identity, topic string, payload []byte) {
	t.Helper()
	user := &livekit.UserPacket{Payload: payload, ParticipantSid: sid, ParticipantIdentity: identity}
	if topic != "" {
		user.Topic = &topic
	}
	frame, err := proto.Marshal(&livekit.DataPacket{Value: &livekit.DataPacket_User{User: user}})
	if err != nil {
		t.Fatal(err)
	}
	r.lanes.HandlePacket(r.plane, frame)
}

func active(sid, identity string) []Participant {
	return []Participant{{SID: sid, Identity: identity, State: "ACTIVE"}}
}

func TestBySIDAMemberThatRejoinsIsANewMember(t *testing.T) {
	r := newRig(t, Config{Prefix: "bitrix24", BySID: true})
	r.plane.SetLocal("PA_7700770")
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	if to := r.addressedTo(t, "PA_7700771"); !slices.Equal(to, []string{"7700771"}) {
		t.Fatalf("addressed to %v", to)
	}
	r.receive(t, "PA_7700771", "7700771", "", []byte("in"))
	r.receive(t, "", "7700771", "", []byte("no sid"))
	r.receive(t, "", "7700779", "", []byte("nobody's"))
	if want := []string{"PA_7700771", "PA_7700771"}; !slices.Equal(r.peers, want) {
		t.Fatalf("delivered from %v, want %v", r.peers, want)
	}

	r.plane.ApplyParticipants(active("PA_7700771b", "7700771"))
	if !slices.Equal(r.departed, []string{"PA_7700771"}) || r.plane.InRoom("PA_7700771") {
		t.Fatalf("departed %v, old key in the room: %v", r.departed, r.plane.InRoom("PA_7700771"))
	}
	if err := r.lanes.SendTo("PA_7700771", []byte("x")); !errors.Is(err, errEnded) {
		t.Fatalf("a send to the old sid = %v", err)
	}
	if to := r.addressedTo(t, "PA_7700771b"); !slices.Equal(to, []string{"7700771"}) {
		t.Fatalf("addressed to %v", to)
	}

	r.plane.ApplyParticipants([]Participant{{SID: "PA_7700771", Identity: "7700771", State: StateDisconnected}})
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	if len(r.departed) != 1 || !slices.Equal(r.plane.RemoteIdentities(), []string{"PA_7700771b"}) {
		t.Fatalf("after late frames: departed %v, roster %v", r.departed, r.plane.RemoteIdentities())
	}

	byIdentity := newRig(t, Config{Prefix: "salutejazz"})
	byIdentity.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	if err := byIdentity.lanes.SendTo("7700771", []byte("hi")); err != nil {
		t.Fatal(err)
	}
	want := DataPacket([]byte("hi"), "", []string{"7700771"}, true)
	if got := byIdentity.next(t); !proto.Equal(got, want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
}

func TestPeerNameIsWhatTheUpperLayerSees(t *testing.T) {
	r := newRig(t, Config{Prefix: "bitrix24", BySID: true, PeerName: func(key string) string { return "p-" + key }})
	r.plane.SetLocal("PA_7700770")
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	if to := r.addressedTo(t, "p-PA_7700771"); !slices.Equal(to, []string{"7700771"}) {
		t.Fatalf("addressed to %v", to)
	}
	r.receive(t, "PA_7700771", "7700771", "", []byte("in"))
	if !slices.Equal(r.peers, []string{"p-PA_7700771"}) {
		t.Fatalf("delivered from %v", r.peers)
	}
	if id := r.lanes.LocalPeerID(); id != "p-PA_7700770" {
		t.Fatalf("LocalPeerID = %q", id)
	}
	if err := r.lanes.SendTo("p-unknown", []byte("x")); !errors.Is(err, errEnded) {
		t.Fatalf("a send to nobody = %v", err)
	}
	if err := r.lanes.ConfirmPeer("p-PA_7700771"); err != nil || r.plane.Confirmed() != "PA_7700771" {
		t.Fatalf("ConfirmPeer = %v, bound to %q", err, r.plane.Confirmed())
	}
}

func TestTheRosterReportsDepartures(t *testing.T) {
	r := newRig(t, Config{Prefix: "salutejazz"})
	list := []Participant{
		{SID: "PA_7700771", Identity: "7700771", State: StateDisconnected},
		{SID: "PA_7700772", Identity: "7700772", State: "ACTIVE"},
	}
	r.plane.ApplyParticipants(list)
	r.plane.ApplyParticipants(list)
	r.plane.Depart("7700771")
	if !slices.Equal(r.departed, []string{"7700771"}) {
		t.Fatalf("departed %v", r.departed)
	}
}

func TestThePrefixStartsEveryLine(t *testing.T) {
	var out bytes.Buffer
	previous, verbose := log.Writer(), logger.IsVerbose()
	log.SetOutput(&out)
	logger.SetVerbose(true)
	t.Cleanup(func() { log.SetOutput(previous); logger.SetVerbose(verbose) })

	lanes := &Lanes{}
	plane := NewPlane(DefaultRelayTiming())
	lanes.Init(Config{Prefix: "bitrix24"}, func() *Plane { return plane }, func() bool { return false })
	r := &rig{lanes: lanes, plane: plane}
	r.receive(t, "PA_7700771", "7700771", WindowTopic, WindowFrame{Kind: WindowMark}.Encode())
	if line := out.String(); !strings.Contains(line, "bitrix24: peer 1 speaks the relay window") {
		t.Fatalf("logged %q", line)
	}
}

// ai-generated: this test. A packet can name a member's new sid before the
// roster does; the old one is gone from then on.
func TestASidFirstHeardInAPacketRetiresTheOldOne(t *testing.T) {
	r := newRig(t, Config{Prefix: "bitrix24", BySID: true})
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	r.receive(t, "PA_7700771b", "7700771", "", []byte("in"))
	if !slices.Equal(r.departed, []string{"PA_7700771"}) || r.plane.InRoom("PA_7700771") {
		t.Fatalf("departed %v, roster %v", r.departed, r.plane.RemoteIdentities())
	}
	if err := r.lanes.SendTo("PA_7700771", []byte("x")); !errors.Is(err, errEnded) {
		t.Fatalf("a send to the old sid = %v", err)
	}
}

// ai-generated: this test. The roster and a packet can each be the first to
// name a member; either way it arrives once.
func TestANewcomerArrivesOnce(t *testing.T) {
	var arrived []string
	r := newRig(t, Config{Prefix: "bitrix24", BySID: true, OnArrive: func(key string) { arrived = append(arrived, key) }})
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	r.plane.ApplyParticipants(active("PA_7700771", "7700771"))
	r.receive(t, "PA_7700772", "7700772", "", []byte("in"))
	r.plane.ApplyParticipants(active("PA_7700772", "7700772"))
	if !slices.Equal(arrived, []string{"PA_7700771", "PA_7700772"}) {
		t.Fatalf("arrived %v", arrived)
	}
}
