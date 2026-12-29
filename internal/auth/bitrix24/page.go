package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	// pageStall is the quiet a page read is given up after, pageTries how
	// often it is asked and pageLimit what all of them may take.
	pageStall = 4 * time.Second
	pageTries = 6
	pageLimit = 30 * time.Second
)

var errStalled = errors.New("no bytes arrived")

// LoadPage loads a conference page and returns its status and body. The page
// is large, and from networks abroad 7 of the portal's 25 addresses send
// 16 KiB of it and then nothing, the same ones every time (measured 12-24
// from two networks): a read that goes quiet for stall is given up and asked
// again on a new connection, which reaches another address as the name's
// answer rotates. Six tries miss once in about two thousand loads. A page
// that breaks off before its end is asked again too, and a slow one that
// keeps coming is read to its end. A stall of 0 is the usual one; request
// builds the request of one try.
func LoadPage(
	ctx context.Context, client *http.Client, stall time.Duration,
	request func(ctx context.Context) (*http.Request, error),
) (int, []byte, error) {
	if stall == 0 {
		stall = pageStall
	}
	ctx, cancel := context.WithTimeout(ctx, pageLimit)
	defer cancel()
	var (
		got   reply
		again bool
		err   error
	)
	for range pageTries {
		got, again, err = askPage(ctx, client, stall, request)
		if !again || ctx.Err() != nil {
			break
		}
	}
	return got.status, got.body, err
}

// askPage is one try at the page. The bool says that the page went quiet or
// broke off, which the next try may not.
func askPage(
	ctx context.Context, client *http.Client, stall time.Duration,
	request func(ctx context.Context) (*http.Request, error),
) (reply, bool, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(stall, func() { cancel(errStalled) })
	defer timer.Stop()
	req, err := request(ctx)
	if err != nil {
		return reply{}, false, err
	}
	// The connection is not used again: over HTTP/2 giving a request up would
	// otherwise leave the next one on the same silent connection.
	req.Close = true
	unbounded := *client
	unbounded.Timeout = 0 // the quiet rule and pageLimit bound it
	read := &kicking{kick: func() { timer.Reset(stall) }}
	got, err := sendThrough(&unbounded, req, stepPage, func(body io.Reader) io.Reader {
		timer.Reset(stall)
		read.r = body
		return read
	})
	// Without an error too: a server may answer the goodbye of a try that was
	// given up by ending the body, and the part it had sent reads as whole.
	if errors.Is(context.Cause(ctx), errStalled) {
		return reply{}, true, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepPage, errStalled)
	}
	return got, read.broke, err
}

// kicking says so at every read that brought something, and keeps whether the
// body broke off before its end.
type kicking struct {
	r     io.Reader
	kick  func()
	broke bool
}

func (k *kicking) Read(p []byte) (int, error) {
	n, err := k.r.Read(p)
	if n > 0 {
		k.kick()
	}
	k.broke = err != nil && !errors.Is(err, io.EOF)
	return n, err //nolint:wrapcheck // a reader hands io.EOF on as it is
}
