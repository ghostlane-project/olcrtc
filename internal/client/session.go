package client

// The client's side of a session's own keys (handshake/session.go,
// muxconn/session.go).

import (
	"fmt"

	"github.com/openlibrecommunity/olcrtc/internal/handshake"
	"github.com/openlibrecommunity/olcrtc/internal/muxconn"
)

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
// the hello goes on.
func (c *Client) leavePrevious(data, control *muxconn.Conn) {
	if c.previous == nil {
		return
	}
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

// sealDatagram seals one datagram under the keys of the session that is up,
// or the room key when there is none.
func (c *Client) sealDatagram(wire []byte) ([]byte, error) {
	if group := c.switchedGroup(); group != nil {
		return group.Seal(nil, wire, udpAAD()) //nolint:wrapcheck // logged by the caller
	}
	return c.keys.SealInto(nil, wire, udpAAD()) //nolint:wrapcheck // logged by the caller
}

// openDatagram is sealDatagram's other half.
func (c *Client) openDatagram(record []byte) ([]byte, error) {
	if group := c.switchedGroup(); group != nil {
		return group.Open(nil, record, udpAAD()) //nolint:wrapcheck // logged by the caller
	}
	return c.keys.OpenInto(nil, record, udpAAD()) //nolint:wrapcheck // logged by the caller
}

// switchedGroup is the pin group of the session that is up, if it runs on
// keys of its own.
func (c *Client) switchedGroup() *muxconn.PinGroup {
	c.sessMu.RLock()
	conn := c.conn
	c.sessMu.RUnlock()
	if conn == nil || !conn.Group().Switched() {
		return nil
	}
	return conn.Group()
}
