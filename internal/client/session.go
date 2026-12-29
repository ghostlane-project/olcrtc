package client

// The client's side of a session's own keys (handshake/session.go,
// muxconn/session.go).

import (
	"errors"
	"fmt"

	"github.com/openlibrecommunity/olcrtc/internal/handshake"
	"github.com/openlibrecommunity/olcrtc/internal/muxconn"
)

// errNoSession is a datagram that has no session to belong to.
var errNoSession = errors.New("no session is up")

// newConns builds the data and control conns of one join, over one group. The
// lanes draw new sender prefixes, so that the service cannot tie this join to
// the last by them.
func (c *Client) newConns() (*muxconn.Conn, *muxconn.Conn) {
	c.keys.Renew()
	group := muxconn.PrePinned(c.keys, "")
	return muxconn.NewGrouped(c.ln, group), muxconn.NewControlGrouped(c.ln, group)
}

// leavePrevious has the hellos of this join preceded by a farewell under the
// keys of the session before it, so that a server that still holds that
// session believes this client is the one that left it. It goes on the conn
// the hello goes on, under a sender prefix of its own: the ones that session
// ran under would tie this join to it.
func (c *Client) leavePrevious(data, control *muxconn.Conn) {
	if c.previous == nil {
		return
	}
	c.previous.Renew()
	if control != nil {
		control.SetLeaving(c.previous)
		return
	}
	data.SetLeaving(c.previous)
}

// adopt takes the session the welcome agreed on into use: from here the conns
// of this join seal under its keys. A server that offered none leaves them on
// the room key.
func (c *Client) adopt(data, control *muxconn.Conn, share *handshake.Share) error {
	data.SetLeaving(nil)
	control.SetLeaving(nil)
	if share == nil {
		return nil
	}
	defer share.Wipe()
	keys, err := c.keys.Session(share.Shared, share.Salt)
	if err != nil {
		return fmt.Errorf("session keys: %w", err)
	}
	data.Group().Adopt(keys)
	c.previous = keys
	return nil
}

// sealDatagram seals one datagram under the keys of the session that is up.
func (c *Client) sealDatagram(wire []byte) ([]byte, error) {
	group := c.datagramGroup()
	if group == nil {
		return nil, errNoSession
	}
	return group.Seal(nil, wire, udpAAD()) //nolint:wrapcheck // logged by the caller
}

// openDatagram is sealDatagram's other half.
func (c *Client) openDatagram(record []byte) ([]byte, error) {
	group := c.datagramGroup()
	if group == nil {
		return nil, errNoSession
	}
	return group.Open(nil, record, udpAAD()) //nolint:wrapcheck // logged by the caller
}

// datagramGroup is the pin group of the session that is up. There is none
// while a handshake runs, and no datagram goes or comes then: whether the
// server has keys for this session is not known yet, and the room key is not
// ours alone.
func (c *Client) datagramGroup() *muxconn.PinGroup {
	c.sessMu.RLock()
	defer c.sessMu.RUnlock()
	if c.conn == nil || c.sessionID == "" {
		return nil
	}
	return c.conn.Group()
}
