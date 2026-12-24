package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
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
	// reasonReplaced is the server's word that somebody else joined with this
	// end's own credentials.
	reasonReplaced = "SIGNALING_SESSION_REPLACED"

	// A guest whose host has not opened the call yet asks again inside one
	// attempt.
	hostRetry = 3 * time.Second
	hostWait  = time.Minute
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

// join gets a session into the call. A guest that finds no host waits for one.
func (s *Session) join(ctx context.Context, refresh bool) error {
	var first time.Time
	for {
		err := s.tryJoin(ctx, refresh)
		if err == nil {
			s.pace.joined()
			return nil
		}
		if s.role != authbx.RoleGuest || !errors.Is(err, authbx.ErrNoHost) {
			return err
		}
		if first.IsZero() {
			first = s.now()
		}
		if s.now().Sub(first)+hostRetry > hostWait {
			return err
		}
		if err := s.sleep(ctx, hostRetry); err != nil {
			return err
		}
		refresh = true
	}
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
