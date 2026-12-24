// Package lkdata is the data half of an engine on a LiveKit room: the two
// data-packet lanes, the room's roster, the peer binding and the relay
// window. An engine negotiates the peer connections its own way, hands each
// attempt's channels to a Plane and embeds Lanes, which carries the session's
// data methods over whichever plane is live.
//
// Both lanes carry LiveKit data packets: a payload is wrapped in a
// UserPacket, the packet is marshalled and written to a publisher channel,
// and the SFU relays it to the room stamped with this participant's identity.
// What is written to the channels of the subscriber peer connection is
// dropped by the SFU, so a lane sends on the publisher's channels and
// receives on the subscriber's.
//
// Peers are known by a member's key: its identity, or with Config.BySID its
// sid, for a service that gives a rejoining member its old identity back.
//
// ai-generated: the whole package (the move out of the salutejazz engine).
package lkdata

import (
	"time"

	"github.com/livekit/protocol/livekit"
	"google.golang.org/protobuf/proto"

	"github.com/openlibrecommunity/olcrtc/internal/relaywin"
)

const (
	// LabelReliable is the data channel LiveKit uses for the reliable lane
	// on both peer connections.
	LabelReliable = "_reliable"
	// LabelLossy is the data channel of the lossy lane.
	LabelLossy = "_lossy"

	// DatagramTopic marks the lossy lane. It is the topic the other engines
	// here publish datagrams under, so a room can hold a LiveKit peer and a
	// peer of this package on the same tunnel.
	DatagramTopic = "olcrtc.udp"

	// StateDisconnected is the state a roster update reports for someone who
	// has left.
	StateDisconnected = "DISCONNECTED"

	// BufferHighWaterMark is how much one publisher channel may hold before
	// the lane it belongs to is over its budget. pion's DataChannel.Send
	// never blocks - it appends to an SCTP pending queue with no bound - so
	// a peer that stops reading turns a writer above into memory here until
	// the process dies. The number is goolom's, which is the one this
	// project has run behind.
	BufferHighWaterMark = 512 * 1024

	// peerPollInterval is how often WaitForPeer looks at the room. The
	// roster and the first frame both arrive on other goroutines.
	peerPollInterval = 50 * time.Millisecond

	// lossyDropLogEvery keeps a lane that is dropping from writing one log
	// line per packet.
	lossyDropLogEvery = 100
)

// Participant is the part of a roster entry that is read. identity is what a
// data packet is addressed to and what the sender is stamped with; state says
// whether the participant is still in the room.
type Participant struct {
	SID      string `json:"sid"`
	Identity string `json:"identity"`
	State    string `json:"state"`
}

// Config is what one engine's lanes differ by.
type Config struct {
	// Prefix starts every log line and error text.
	Prefix string
	// Timing paces the relay window of a plane Lanes.NewPlane makes; the
	// zero value is DefaultRelayTiming.
	Timing relaywin.Timing

	// ErrClosed is returned once the session or the attempt has ended,
	// ErrNoChannel when no channel can carry a payload, and ErrEnded when
	// the destination's session has ended.
	ErrClosed, ErrNoChannel, ErrEnded error

	// Closing is closed when the session closes, which releases a held
	// sender. Nil means only the plane's end does.
	Closing <-chan struct{}
	// SubscriberConnected reports whether the live subscriber peer
	// connection is up. Nil means it is not.
	SubscriberConnected func() bool

	// BySID keys a member by its sid instead of its identity.
	BySID bool
	// PeerName is the peer id the upper layer sees for a key. Nil means the
	// key itself.
	PeerName func(key string) string
	// OnDepart is called once with each key that departs, OnArrive with each
	// that enters the roster.
	OnDepart, OnArrive func(key string)

	OnData, OnDatagram         func([]byte)
	OnPeerData, OnPeerDatagram func(peerID string, data []byte)
}

// DataPacket builds the packet the SFU relays. LiveKit 1.5.3 reads the kind
// and the destinations off the fields that later versions deprecated; the
// current fields are filled in too, so the same frame reaches a newer server
// unchanged.
func DataPacket(payload []byte, topic string, dest []string, reliable bool) *livekit.DataPacket {
	user := &livekit.UserPacket{
		Payload:               payload,
		DestinationIdentities: dest,
	}
	if topic != "" {
		user.Topic = proto.String(topic)
	}
	kind := livekit.DataPacket_LOSSY
	if reliable {
		kind = livekit.DataPacket_RELIABLE
	}
	return &livekit.DataPacket{
		Kind:                  kind,
		DestinationIdentities: dest,
		Value:                 &livekit.DataPacket_User{User: user},
	}
}

// SenderIdentity is who sent one data packet, and whether the room named
// them by identity. LiveKit 1.5.3 stamps the user packet and falls back to
// the sid for a participant it has no identity for; later versions stamp the
// packet around it instead. The sid names the same participant, so it is
// reported as the sender, but it is not an identity and the roster does not
// take it.
func SenderIdentity(packet *livekit.DataPacket) (string, bool) {
	user := packet.GetUser()
	if identity := user.GetParticipantIdentity(); identity != "" { //nolint:staticcheck // 1.5.3 wire
		return identity, true
	}
	if sid := user.GetParticipantSid(); sid != "" { //nolint:staticcheck // 1.5.3 wire
		return sid, false
	}
	identity := packet.GetParticipantIdentity()
	return identity, identity != ""
}
