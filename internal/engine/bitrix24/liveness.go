package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"fmt"
	"time"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// Every way a call ends, as the log says it.
const (
	lostSocket = "socket closed"
	lostLeave  = "leave"
	lostSilent = "signal silent"
	lostICE    = "ice failed"
	// lostClosed is the server closing a peer connection under a live
	// signalling socket, which leaves no ICE to fail.
	lostClosed = "peer closed"
	lostHost   = "host left"
	// lostSignalling is a frame this end could not act on.
	lostSignalling = "bad signal"

	// silenceRule names what a quiet signalling socket is measured by. The
	// server answers every ping, so with "pong" silence is a dead link.
	silenceRule = silencePong
	silencePong = "pong"

	defaultSilence = 30 * time.Second
	// helloRun is how long after a join a newcomer is left to the hello the
	// client still repeats. It outlasts one hello (handshake.DefaultTimeout),
	// or a member that comes and goes would cut every hello short.
	helloRun = 16 * time.Second

	// reasonReplaced is the server's word that somebody else joined with this
	// end's own credentials.
	reasonReplaced = "SIGNALING_SESSION_REPLACED"
)

// lost is the one way the end of an attempt is heard. A join still waited on
// fails with err; a joined attempt that is the current one asks for a rejoin.
func (s *Session) lost(c *call, reason string, err error) {
	if c.plane.Done() {
		return
	}
	first, live := c.fail(err)
	if !first || !live || s.closed.Load() || c.n != s.attempt() {
		return
	}
	logger.Infof("bitrix24: rejoining: %s", reason)
	s.Request(s.closed.Load(), false)
}

// onLeave is the server ending this end's call. Two ends that hold one pair
// would replace each other for ever, each rejoin a success, so being replaced
// counts against the pace.
func (s *Session) onLeave(c *call, reason string) {
	if reason == reasonReplaced && c.joined() {
		s.replaced.Store(true)
	}
	s.lost(c, lostLeave, errLeft)
}

// onDepart is the roster's word that a member is gone. A guest has nobody to
// talk to once the host it confirmed is.
func (s *Session) onDepart(sid string) {
	c := s.cur.Load()
	if s.role != authbx.RoleGuest || c == nil || c.plane.Confirmed() != sid {
		return
	}
	s.lost(c, lostHost, errHostLeft)
}

// onArrive is the roster's word of a newcomer. A guest that found no host in
// the call says hello for 15 s; after that its client would next try in half
// a minute or more. The newcomer may be the host, so the hello starts again
// now, unless one is still running that reaches the newcomer by itself. The
// first hello of a session is its opener's, who restarts nothing under it.
func (s *Session) onArrive(string) {
	c := s.cur.Load()
	if s.role != authbx.RoleGuest || !s.met.Load() || c == nil || !c.healthy() || c.plane.Confirmed() != "" {
		return
	}
	asked, now := s.asked.Load(), s.age()
	if now-asked < int64(helloRun) || !s.asked.CompareAndSwap(asked, now) {
		return
	}
	logger.Infof("bitrix24: somebody came: asking for the host again")
	s.NotifyReconnect()
}

// ConfirmPeer binds the session to the peer the handshake settled on.
func (s *Session) ConfirmPeer(peerID string) error {
	if err := s.Lanes.ConfirmPeer(peerID); err != nil {
		return err //nolint:wrapcheck // the lanes' own words are the answer
	}
	s.met.Store(true)
	return nil
}

// age is how long the session has existed, which no clock change touches.
func (s *Session) age() int64 { return int64(s.now().Sub(s.born)) }

// watchSilence ends an attempt whose server has stopped talking.
func (s *Session) watchSilence(c *call, sig *signal, timeout time.Duration) {
	if silenceRule != silencePong {
		return
	}
	if timeout <= 0 {
		timeout = defaultSilence
	}
	ticker := time.NewTicker(timeout / 4)
	defer ticker.Stop()
	for {
		select {
		case <-sig.done:
			return
		case <-ticker.C:
			if sig.silentFor() > timeout {
				s.lost(c, lostSilent, errSilent)
				return
			}
		}
	}
}

// join gets a session into the call. The wait for a host that has not opened
// it yet is the provider's, inside the refresh.
func (s *Session) join(ctx context.Context, refresh bool) error {
	if err := s.tryJoin(ctx, refresh); err != nil {
		return err
	}
	s.pace.joined()
	return nil
}

// pause waits for d unless ctx or the session ends first.
func (s *Session) pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("bitrix24: rejoin cancelled: %w", ctx.Err())
	case <-s.closeCh:
		return ErrSessionClosed
	}
}
