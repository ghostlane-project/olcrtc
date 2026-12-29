package server

// The server's side of a session's own keys (handshake/session.go,
// muxconn/session.go): what it answers a hello with, and what it does when a
// client says it has left its session.

import (
	"context"

	"github.com/xtaci/smux"

	"github.com/openlibrecommunity/olcrtc/internal/handshake"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
	"github.com/openlibrecommunity/olcrtc/internal/muxconn"
)

// closeReasonRestarted is the reason a session is closed with when its client
// started another under the same identity.
const closeReasonRestarted = "restarted"

// terms is what a hello read on a conn of group is answered with. The
// session's keys derive from the room key the group is pinned to and are held
// by the group before the welcome is written.
func (s *Server) terms(group *muxconn.PinGroup) handshake.Terms {
	terms := handshake.Terms{PeerID: s.localPeerID(), Identity: s.identity}
	if group == nil {
		return terms
	}
	terms.Agree = func(share *handshake.Share) bool {
		entry := group.Pinned()
		if entry == nil {
			return false
		}
		keys, err := entry.Keys.Session(share.Shared, share.Salt)
		if err != nil {
			logger.Warnf("session keys: %v", err)
			return false
		}
		return group.Offer(keys)
	}
	return terms
}

func (s *Server) currentGroup() *muxconn.PinGroup {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return s.group
}

// linkGroup builds the pin group of a single-link session generation.
func (s *Server) linkGroup(ctx context.Context) *muxconn.PinGroup {
	group := muxconn.NewPinGroupFrom(s.ring)
	group.SetLeftHandler(func(control bool, frames []byte) {
		if s.linkLeft(ctx, group) && frames != nil {
			s.pushLink(group, control, frames)
		}
	})
	return group
}

// watchPeerGroup has the peer session of group on peerID replaced when the
// client there leaves it.
func (s *Server) watchPeerGroup(peerID string, group *muxconn.PinGroup) {
	group.SetLeftHandler(func(control bool, frames []byte) {
		if s.peerClientLeft(peerID, group) && frames != nil {
			s.pushPeer(peerID, group, control, frames)
		}
	})
}

// peerClientLeft ends the session a routed peer's client has left, without a
// word to it. The peer's next record builds a new one, under the room key.
func (s *Server) peerClientLeft(peerID string, group *muxconn.PinGroup) bool {
	s.sessMu.RLock()
	peer := s.peerSessions[peerID]
	s.sessMu.RUnlock()
	if peer == nil || peer.group != group {
		return false
	}
	logger.Infof("server: peer %s left its session - ready for a new one", peerID)
	s.endPeer(peer, closeReasonRestarted, false)
	s.closePeerUDPFlows(peerID)
	return true
}

// linkLeft is peerClientLeft for a server that does not route peers: the one
// session is replaced. The session ends here and its control loop stops
// before its conns close, so neither the accept loop nor liveness reads the
// close as a dead link and rebuilds the carrier.
func (s *Server) linkLeft(ctx context.Context, group *muxconn.PinGroup) bool {
	s.sessMu.Lock()
	if s.group != group {
		s.sessMu.Unlock()
		return false
	}
	session, sessionID, stop := s.session, s.sessionID, s.controlStop
	if session == nil {
		session = s.controlSess
	}
	s.sessionID, s.deviceID, s.controlStop = "", "", nil
	s.sessMu.Unlock()
	logger.Infof("server: the client left its session - ready for a new one")
	if stop != nil {
		stop()
	}
	if sessionID != "" {
		s.onClose(sessionID, closeReasonRestarted)
		s.trackPeerClose(sessionID, closeReasonRestarted)
	}
	s.reinstallSessionFor(ctx, session, closeReasonRestarted)
	return true
}

// replaced reports whether session is one the single link no longer runs.
func (s *Server) replaced(session *smux.Session) bool {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return session != nil && session != s.session && session != s.controlSess
}

// pushPeer gives the frames a returning client announced itself with to a new
// session of its peer, on the key they opened under, left's.
func (s *Server) pushPeer(peerID string, left *muxconn.PinGroup, control bool, frames []byte) {
	var peer *peerSession
	var conn *muxconn.Conn
	if control {
		if peer = s.getOrCreatePeerControlSession(peerID); peer != nil {
			conn, _ = peer.controlPlane()
		}
	} else if peer = s.getPeerSession(peerID); peer != nil {
		conn = peer.dataConn()
	}
	if conn != nil && peer.group.PairAs(left) {
		conn.PushOpened(frames)
	}
}

// pushLink is pushPeer for the single link.
func (s *Server) pushLink(left *muxconn.PinGroup, control bool, frames []byte) {
	s.sessMu.RLock()
	conn, group := s.conn, s.group
	if control {
		conn = s.controlConn
	}
	s.sessMu.RUnlock()
	if conn != nil && group.PairAs(left) {
		conn.PushOpened(frames)
	}
}
