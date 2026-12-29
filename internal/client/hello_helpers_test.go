package client

import (
	"context"
	"time"

	"github.com/xtaci/smux"
)

// openControlStreamTimeout is openSession without a pinned server, for the
// tests of the hello race.
func openControlStreamTimeout(
	ctx context.Context,
	session *smux.Session,
	deviceID string,
	claims map[string]any,
	timeout time.Duration,
) (*smux.Stream, string, string, error) {
	r := openSession(ctx, session, deviceID, claims, timeout, nil)
	return r.stream, r.sessionID, r.peerID, r.err
}
