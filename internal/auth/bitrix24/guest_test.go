package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
)

// waits records a provider's waits and takes no time over them.
func waits(p *Provider) *[]time.Duration {
	var got []time.Duration
	now := time.Date(2026, time.August, 11, 12, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	p.sleep = func(_ context.Context, d time.Duration) error {
		now = now.Add(d)
		got = append(got, d)
		return nil
	}
	return &got
}

func pageAnswer() fakeAnswer { return goodAnswers()[stepGet] }

func noCall() fakeAnswer {
	return fakeAnswer{body: `{"status":"success","data":{"success":false},"errors":[]}`}
}

func mustIssue(t *testing.T, p *Provider) {
	t.Helper()
	if _, err := issue(t, p, fakeRoomID); err != nil {
		t.Fatal(err)
	}
}

func counts(t *testing.T, f *fake, page, register, call, balancer int) {
	t.Helper()
	got := []int{len(f.requests(stepGet)), len(f.requests(stepReg)), len(f.requests(stepCall)), len(f.requests(stepLB))}
	if want := []int{page, register, call, balancer}; !slices.Equal(got, want) {
		t.Fatalf("page, register, tryJoinCall, balancer = %v, want %v", got, want)
	}
}

// h2 serves f over HTTP/2, where giving a request up leaves its connection.
func h2(t *testing.T, f *fake) *Provider {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(f.serve))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	client := dialingClient(srv.Listener.Addr().String())
	transport, _ := client.Transport.(*http.Transport)
	transport.ForceAttemptHTTP2, transport.DisableKeepAlives = true, false
	p := New()
	p.client = client
	return p
}

func TestAStalledPageIsAskedAgainOnANewConnection(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	stalled := pageAnswer()
	stalled.stall = true
	f.queue(stepGet, stalled, pageAnswer())
	p := h2(t, f)
	p.stall = 300 * time.Millisecond
	mustIssue(t, p)
	pages := f.requests(stepGet)
	if len(pages) != 2 || pages[0].from == pages[1].from {
		t.Fatalf("%d page requests, from %q and %q", len(pages), pages[0].from, pages[len(pages)-1].from)
	}
}

func TestAPageThatAlwaysStallsIsGivenUp(t *testing.T) {
	t.Parallel()
	stalled := pageAnswer()
	stalled.stall = true
	f := newFake(t, map[string]fakeAnswer{stepGet: stalled})
	p := f.provider()
	p.stall = 200 * time.Millisecond
	_, err := issue(t, p, fakeRoomID)
	checkClass(t, err, "unreachable")
	counts(t, f, pageTries, 0, 0, 0)
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

// A server may answer the goodbye of a request that was given up by ending the
// body as if it were whole.
func TestAPageThatEndsWhenGivenUpIsAskedAgain(t *testing.T) {
	t.Parallel()
	asked := 0
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		asked++
		body := io.Reader(strings.NewReader("whole"))
		if asked == 1 {
			body = io.MultiReader(strings.NewReader("part"), readFunc(func([]byte) (int, error) {
				<-r.Context().Done()
				return 0, io.EOF
			}))
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body), Request: r}, nil
	})}
	status, body, err := LoadPage(context.Background(), client, 50*time.Millisecond,
		func(ctx context.Context) (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/", http.NoBody)
		})
	if err != nil || status != http.StatusOK || string(body) != "whole" || asked != 2 {
		t.Fatalf("status %d, body %q, %d tries, %v", status, body, asked, err)
	}
}

func TestAPageThatBreaksOffIsAskedAgain(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	cut := pageAnswer()
	cut.cut = true
	f.queue(stepGet, cut, cut, pageAnswer())
	mustIssue(t, h2(t, f))
	counts(t, f, 3, 1, 1, 1)
}

func TestAPageThatAlwaysBreaksOffIsGivenUp(t *testing.T) {
	t.Parallel()
	cut := pageAnswer()
	cut.cut = true
	f := newFake(t, map[string]fakeAnswer{stepGet: cut})
	_, err := issue(t, f.provider(), fakeRoomID)
	checkClass(t, err, "unreachable")
	counts(t, f, pageTries, 0, 0, 0)
}

func TestASlowPageThatKeepsComingIsNotAStall(t *testing.T) {
	t.Parallel()
	slow := pageAnswer()
	slow.drip = 8
	f := newFake(t, map[string]fakeAnswer{stepGet: slow})
	p := f.provider()
	p.stall = 500 * time.Millisecond
	mustIssue(t, p)
	counts(t, f, 1, 1, 1, 1)
}

func TestARejoinUsesThePageItHas(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	p := f.provider()
	mustIssue(t, p)
	f.queue(stepCall, fakeAnswer{status: http.StatusUnauthorized, body: `{"status":"error","errors":[` +
		`{"code":"invalid_csrf","customData":{"csrf":"` + fakeCSRF + `"}}]}`}, goodAnswers()[stepCall])
	mustIssue(t, p)
	counts(t, f, 1, 2, 3, 2)
}

func TestAStepThatFailsOnAKeptPageReadsThePageAgain(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	p := f.provider()
	mustIssue(t, p)
	f.queue(stepReg, fakeAnswer{status: http.StatusInternalServerError}, goodAnswers()[stepReg])
	mustIssue(t, p)
	counts(t, f, 2, 3, 2, 2)

	f.queue(stepReg, fakeAnswer{status: http.StatusBadRequest})
	f.queue(stepGet, fakeAnswer{status: http.StatusNotFound})
	_, err := issue(t, p, fakeRoomID)
	checkClass(t, err, "conference gone")
	counts(t, f, 3, 4, 2, 2)
}

func TestARefusedJoinNamesThePortalsCode(t *testing.T) {
	t.Parallel()
	for _, row := range []struct{ name, errors, want string }{
		{"empty custom data is a list", `{"code":"call_not_found","message":"no","customData":[]}`, "refused: call_not_found"},
		{"no custom data", `{"code":"ACCESS_DENIED"}`, "refused: ACCESS_DENIED"},
		{"a number", `{"code":0,"customData":null}`, "refused: 0"},
		{"a csrf refusal without a token", `{"code":"invalid_csrf","customData":[]}`, "refused: invalid_csrf"},
		{"a code that is a text", `{"code":"no call in chat86420 of acme","customData":[]}`, "refused: an unknown code"},
		{"no reason", ``, "refused"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			body := `{"status":"error","data":null,"errors":[` + row.errors + `]}`
			f := newFake(t, map[string]fakeAnswer{stepCall: {body: body}})
			_, err := issue(t, f.provider(), fakeRoomID)
			checkClass(t, err, "unreachable")
			if err == nil || !strings.HasSuffix(err.Error(), stepJoin+": "+row.want) {
				t.Fatalf("error %v, want it to end in %q", err, row.want)
			}
		})
	}
}

func TestAGuestWaitsForItsHost(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	f.queue(stepCall, noCall(), noCall(), noCall(), noCall(), noCall(), goodAnswers()[stepCall])
	p := f.provider()
	slept := waits(p)
	mustIssue(t, p)
	if want := slices.Repeat([]time.Duration{3 * time.Second}, 5); !slices.Equal(*slept, want) {
		t.Fatalf("waits %v", *slept)
	}
	counts(t, f, 1, 1, 6, 1)
}

func TestAGuestGivesUpOnItsHostAfterAMinute(t *testing.T) {
	t.Parallel()
	f := newFake(t, map[string]fakeAnswer{stepCall: noCall()})
	p := f.provider()
	slept := waits(p)
	_, err := issue(t, p, fakeRoomID)
	checkClass(t, err, "no host")
	if len(*slept) != 20 {
		t.Fatalf("%d waits", len(*slept))
	}
	counts(t, f, 1, 1, 21, 0)
	// A page that led to no host for a minute is not kept.
	_, err = issue(t, p, fakeRoomID)
	checkClass(t, err, "no host")
	counts(t, f, 2, 2, 42, 0)
}

func TestTheBalancersNoIsWaitedOnToo(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	no := fakeAnswer{status: http.StatusNotFound}
	f.queue(stepLB, no, no, goodAnswers()[stepLB])
	p := f.provider()
	waits(p)
	mustIssue(t, p)
	counts(t, f, 1, 1, 3, 3)
}

func TestATokenRefusedWhileWaitingIsAskedForAgain(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	f.queue(stepCall, noCall(), fakeAnswer{status: http.StatusUnauthorized, body: `{"status":"error"}`},
		goodAnswers()[stepCall])
	p := f.provider()
	waits(p)
	mustIssue(t, p)
	counts(t, f, 2, 2, 3, 1)
}

func TestAWaitForTheHostEndsWithItsContext(t *testing.T) {
	t.Parallel()
	f := newFake(t, map[string]fakeAnswer{stepCall: noCall()})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	p := f.provider()
	p.sleep, p.now = nil, nil
	_, err := p.Issue(ctx, auth.Config{RoomURL: fakeRoomID, Name: "Guest"})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrNoHost) {
		t.Fatalf("Issue = %v", err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Fatalf("took %s", took)
	}
}

func TestTheBalancerIsAskedCrossSite(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	mustIssue(t, f.provider())
	if got := f.requests(stepLB)[0].header.Get("Sec-Fetch-Site"); got != "cross-site" {
		t.Errorf("balancer: %q", got)
	}
	if got := f.requests(stepReg)[0].header.Get("Sec-Fetch-Site"); got != "same-origin" {
		t.Errorf("portal: %q", got)
	}
}
