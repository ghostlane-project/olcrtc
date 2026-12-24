package salutejazz

import (
	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/engine/lkdata"
)

// The data plane is internal/engine/lkdata, embedded in Session. What is here
// is what SaluteJazz configures it with.

// The capability interfaces the transport layer type-asserts on. A session
// that carries bytes for the tunnel has to satisfy every one of them: the
// datachannel transport reaches SendTo, SendDatagram and the peer binding
// only through these.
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

// initLanes sets the data half up over the live attempt.
//
// ai-generated: initLanes and the wrappers below.
func (s *Session) initLanes(cfg engine.Config) {
	s.Init(lkdata.Config{
		Prefix:              "salutejazz",
		ErrClosed:           ErrSessionClosed,
		ErrNoChannel:        ErrNoDataChannel,
		ErrEnded:            ErrDestinationEnded,
		Closing:             s.closeCh,
		SubscriberConnected: s.subscriberConnected,
		OnData:              cfg.OnData,
		OnDatagram:          cfg.OnDatagram,
		OnPeerData:          cfg.OnPeerData,
		OnPeerDatagram:      cfg.OnPeerDatagram,
	}, s.plane, s.closed.Load)
}

// plane is the live attempt's data half, or nil.
func (s *Session) plane() *lkdata.Plane {
	if gen := s.current(); gen != nil {
		return gen.plane
	}
	return nil
}

func (s *Session) handleDataPacket(gen *generation, frame []byte) {
	s.HandlePacket(gen.plane, frame)
}

func (s *Session) publisherChannel(reliable bool) *webrtc.DataChannel {
	return s.PublisherChannel(reliable)
}

func (s *Session) hasPeer() bool { return s.HasPeer() }
