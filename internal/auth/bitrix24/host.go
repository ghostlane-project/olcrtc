package bitrix24

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"

	"github.com/google/uuid"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
)

// pairJoins is how many pairs one Issue tries: the one at hand and, if the
// service refuses it, one more that is asked for or read at once.
const pairJoins = 2

// host opens the call with a pair it is handed; it never asks the portal.
func (f *flight) host(ctx context.Context) (auth.Credentials, error) {
	source := f.cfg.HostPair
	f.hide(os.Getenv(PairKeyEnv), source.URL)
	if u, err := url.Parse(source.URL); err == nil {
		f.hide(u.Hostname())
	}
	key := pairKey{source: source, room: f.room.ID()}
	var status int
	for range pairJoins {
		pair, err := f.pair(ctx, key)
		if err != nil {
			return auth.Credentials{}, err
		}
		f.hide(pair.CallToken, pair.UserToken)
		var joined lbAnswer
		joined, status, err = f.join(ctx, lbRequest(pair.UserToken, pair.CallToken, uuid.NewString()), true)
		switch {
		case err != nil:
			return auth.Credentials{}, err
		case refusesPair(status, joined):
			f.p.drop(key)
		case status != http.StatusOK:
			return auth.Credentials{}, badStatus(ErrUnreachable, stepBalancer, status)
		case !joined.usable():
			return auth.Credentials{}, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepBalancer, errBadAnswer)
		default:
			return f.credentials(RoleHost, joined), nil
		}
	}
	return auth.Credentials{}, badStatus(ErrPairRefused, stepBalancer, status)
}

// refusesPair says whether the load balancer refused the pair: a 4xx without
// join data, unless it only asks to be tried later.
func refusesPair(status int, joined lbAnswer) bool {
	later := status == http.StatusRequestTimeout || status == http.StatusTooManyRequests
	return status >= 400 && status < 500 && !later && joined.RoomData == ""
}
