package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
)

const (
	fakePairHost  = "coord.example.test"
	fakePairURL   = "https://coord.example.test/api/v1/agent/olcrtc/bitrix24/pair"
	fakePairKey   = "00112233445566778899aabbccddeeff"
	fakeUserToken = "eyJhbGciOiJIUzI1NiJ9.eyJ1c2VyIjoxfQ.dXNlci1zaWc"
	fakeHostUUID  = "66666666-7777-4888-8999-aaaaaaaaaaaa"
)

func pairBody(userToken string, reuse int) string {
	raw, err := json.Marshal(Pair{CallToken: fakeCallToken, UserToken: userToken, ReuseSecs: reuse})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func pairAnswer(userToken string, reuse int) fakeAnswer {
	return fakeAnswer{body: pairBody(userToken, reuse)}
}

var refusedJoin = fakeAnswer{status: http.StatusForbidden, body: `{"error":{"code":12,"message":"token version mismatch"}}`}

// hostBed is a fake coordinator, a fake load balancer and a clock. The portal
// is the load balancer's server too, and any request for it fails the test.
type hostBed struct {
	t     *testing.T
	lb    *fake
	coord *httptest.Server
	p     *Provider

	mu      sync.Mutex
	now     time.Time
	answers []fakeAnswer // the last one repeats
	asks    []seen
}

func newBed(t *testing.T, answers ...fakeAnswer) *hostBed {
	t.Helper()
	t.Setenv(PairKeyEnv, fakePairKey)
	b := &hostBed{t: t, lb: newFake(t, nil), now: time.Unix(1_800_000_000, 0), answers: answers}
	b.coord = httptest.NewTLSServer(http.HandlerFunc(b.serve))
	t.Cleanup(b.coord.Close)
	b.p = New()
	b.p.client = routingClient(map[string]string{
		fakePairHost + ":443":   b.coord.Listener.Addr().String(),
		"slb.bitrix24.tech:443": b.lb.srv.Listener.Addr().String(),
		fakePortal + ":443":     b.lb.srv.Listener.Addr().String(),
	})
	b.p.now = b.clock
	t.Cleanup(func() {
		for _, c := range b.lb.requests("") {
			if c.step != stepLB {
				t.Errorf("the host sent %s %s%s", c.method, c.host, c.path)
			}
		}
	})
	return b
}

// routingClient is a client that reaches the address given for each host.
func routingClient(routes map[string]string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, host string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, routes[host])
		},
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the fake's own certificate
		DisableKeepAlives: true,
	}}
}

func (b *hostBed) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	b.mu.Lock()
	b.asks = append(b.asks, seen{
		method: r.Method, host: r.Host, path: r.URL.Path, body: string(body), header: r.Header.Clone(),
	})
	var a fakeAnswer
	if len(b.answers) > 0 {
		a = b.answers[0]
		if len(b.answers) > 1 {
			b.answers = b.answers[1:]
		}
	}
	b.mu.Unlock()
	for k, v := range a.header {
		w.Header().Set(k, v)
	}
	if a.status != 0 {
		w.WriteHeader(a.status)
	}
	_, _ = w.Write([]byte(a.body))
}

func (b *hostBed) clock() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.now
}

func (b *hostBed) advance(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.now = b.now.Add(d)
}

func (b *hostBed) answer(a ...fakeAnswer) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.answers = a
}

func (b *hostBed) asked() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.asks)
}

func (b *hostBed) issue(source auth.HostPair) (auth.Credentials, error) {
	return b.p.Issue(context.Background(), auth.Config{RoomURL: fakeRoomID, HostPair: source})
}

func (b *hostBed) join() (auth.Credentials, error) { return b.issue(auth.HostPair{URL: fakePairURL}) }

func (b *hostBed) mustJoin() {
	b.t.Helper()
	if _, err := b.join(); err != nil {
		b.t.Fatal(err)
	}
}

func (b *hostBed) joins() []lbBody {
	b.t.Helper()
	calls := b.lb.requests(stepLB)
	out := make([]lbBody, 0, len(calls))
	for _, c := range calls {
		var body lbBody
		if err := json.Unmarshal([]byte(c.body), &body); err != nil {
			b.t.Fatal(err)
		}
		out = append(out, body)
	}
	return out
}

func (b *hostBed) lastUserToken() string {
	b.t.Helper()
	j := b.joins()
	if len(j) == 0 {
		b.t.Fatal("no join")
	}
	return j[len(j)-1].UserToken
}

func TestTheHostAsksAndJoinsAtOnce(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 0))
	creds, err := b.join()
	if err != nil {
		t.Fatal(err)
	}
	checkCreds(t, creds, RoleHost)
	b.mustJoin()

	ask := b.asks[0]
	if ask.method != http.MethodPost || ask.host != fakePairHost || ask.path != "/api/v1/agent/olcrtc/bitrix24/pair" {
		t.Errorf("ask = %s %s%s", ask.method, ask.host, ask.path)
	}
	if ask.body != askBody(fakeRoomID) || ask.header.Get(PairKeyHeader) != fakePairKey ||
		ask.header.Get("Content-Type") != "application/json" || ask.header.Get("Accept") != "application/json" {
		t.Errorf("ask body %q, headers %v", ask.body, ask.header)
	}
	lb := b.lb.requests(stepLB)
	checkBalancer(t, lb[0], "true", lb[0].body)
	j := b.joins()
	for _, got := range j {
		if got.CallToken != fakeCallToken || got.UserToken != fakeUserToken || got.InstanceID != instanceID {
			t.Errorf("join = %+v", got)
		}
	}
	if j[0].CallUUID == j[1].CallUUID || len(j[0].CallUUID) != 36 {
		t.Errorf("call UUIDs %q, %q", j[0].CallUUID, j[1].CallUUID)
	}
}

func TestReuseFollowsTheAnswer(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 43200))
	b.mustJoin()
	b.advance(time.Hour)
	b.mustJoin()
	if n := b.asked(); n != 1 {
		t.Fatalf("%d asks within the reuse time", n)
	}
	b.advance(43201*time.Second - time.Hour)
	b.mustJoin()
	if n := b.asked(); n != 2 {
		t.Fatalf("%d asks after the reuse time", n)
	}

	b = newBed(t, pairAnswer(fakeUserToken, 0))
	b.mustJoin()
	b.mustJoin()
	if n := b.asked(); n != 2 {
		t.Fatalf("%d asks with reuse 0", n)
	}
}

func TestNoAnswerTriesTheHeldPair(t *testing.T) {
	rows := map[string]fakeAnswer{
		"coordinator closed": {},
		"503":                {status: http.StatusServiceUnavailable, header: map[string]string{"Retry-After": "30"}},
		"429":                {status: http.StatusTooManyRequests},
		"500":                {status: http.StatusInternalServerError},
		"200 without a pair": {body: `{}`},
	}
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			broken := func(b *hostBed) {
				b.answer(row)
				if name == "coordinator closed" {
					b.coord.Close()
				}
			}
			b := newBed(t, pairAnswer(fakeUserToken, 0))
			b.mustJoin()
			b.advance(24 * time.Hour)
			broken(b)
			b.mustJoin()
			if got := b.lastUserToken(); got != fakeUserToken {
				t.Errorf("joined with %q", got)
			}

			b = newBed(t)
			broken(b)
			_, err := b.join()
			checkClass(t, err, "unreachable")
			if n := len(b.joins()); n != 0 {
				t.Errorf("%d joins without a pair", n)
			}
		})
	}
}

func TestRetryAfterHoldsTheAsks(t *testing.T) {
	for _, row := range []struct {
		header         string
		quiet, resumed time.Duration
	}{
		{"30", 10 * time.Second, 31 * time.Second},
		{"3600", 59 * time.Second, 61 * time.Second},
	} {
		for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
			b := newBed(t, fakeAnswer{status: status, header: map[string]string{"Retry-After": row.header}})
			for _, at := range []time.Duration{0, row.quiet} {
				b.advance(at)
				_, err := b.join()
				checkClass(t, err, "unreachable")
			}
			if n := b.asked(); n != 1 {
				t.Errorf("%d Retry-After %s: %d asks while held", status, row.header, n)
			}
			b.advance(row.resumed - row.quiet)
			_, err := b.join()
			checkClass(t, err, "unreachable")
			if n := b.asked(); n != 2 {
				t.Errorf("%d Retry-After %s: %d asks after the hold", status, row.header, n)
			}
		}
	}
}

func TestARefusedPairIsAskedForAgainOnce(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 0), pairAnswer(fakeGuestToken, 0))
	b.lb.answers[stepLB] = []fakeAnswer{refusedJoin, goodAnswers()[stepLB]}
	b.mustJoin()
	if b.asked() != 2 || len(b.joins()) != 2 || b.lastUserToken() != fakeGuestToken {
		t.Errorf("accepted: %d asks, %d joins", b.asked(), len(b.joins()))
	}

	b = newBed(t, pairAnswer(fakeUserToken, 0))
	b.lb.answers[stepLB] = []fakeAnswer{refusedJoin}
	_, err := b.join()
	checkClass(t, err, "pair refused")
	if b.asked() != 2 || len(b.joins()) != 2 {
		t.Errorf("refused: %d asks, %d joins", b.asked(), len(b.joins()))
	}

	b = newBed(t, pairAnswer(fakeUserToken, 43200), pairAnswer(fakeGuestToken, 43200))
	b.mustJoin()
	b.lb.answers[stepLB] = []fakeAnswer{refusedJoin, goodAnswers()[stepLB]}
	b.mustJoin()
	if b.asked() != 2 || len(b.joins()) != 3 || b.lastUserToken() != fakeGuestToken {
		t.Errorf("held: %d asks, %d joins", b.asked(), len(b.joins()))
	}
}

func TestABalancerFailureKeepsThePair(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 43200))
	b.mustJoin()
	for _, status := range []int{http.StatusInternalServerError, http.StatusTooManyRequests} {
		b.lb.answers[stepLB] = []fakeAnswer{{status: status}}
		_, err := b.join()
		checkClass(t, err, "unreachable")
	}
	b.lb.answers[stepLB] = []fakeAnswer{goodAnswers()[stepLB]}
	b.mustJoin()
	if n := b.asked(); n != 1 {
		t.Errorf("%d asks, the pair was dropped", n)
	}
}

func TestAnAskRefusalIsPairRefused(t *testing.T) {
	for _, status := range []int{401, 403, 404, 409} {
		b := newBed(t, pairAnswer(fakeUserToken, 0))
		b.mustJoin()
		b.answer(fakeAnswer{status: status})
		_, err := b.join()
		checkClass(t, err, "pair refused")
		b.answer(fakeAnswer{status: http.StatusInternalServerError})
		_, err = b.join()
		checkClass(t, err, "unreachable")
		if n := len(b.joins()); n != 1 {
			t.Errorf("%d: %d joins, the dropped pair was used", status, n)
		}
	}
}

func TestAskAnswersSortIntoClasses(t *testing.T) {
	for _, row := range askRows {
		t.Run(row.Name, func(t *testing.T) {
			b := newBed(t, row.answer())
			_, err := b.join()
			if row.Class == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			checkClass(t, err, row.Class)
		})
	}
}

func TestThePairFileIsReadAtEveryJoin(t *testing.T) {
	b := newBed(t)
	path := filepath.Join(t.TempDir(), "pair.json")
	write := func(body string, mode os.FileMode) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	join := func() error {
		_, err := b.issue(auth.HostPair{File: path})
		return err
	}
	for _, token := range []string{fakeUserToken, fakeGuestToken} {
		write(pairBody(token, 43200), 0o600)
		if err := join(); err != nil {
			t.Fatal(err)
		}
		if b.lastUserToken() != token {
			t.Errorf("joined with %q, want %q", b.lastUserToken(), token)
		}
	}
	if runtime.GOOS != "windows" {
		write(pairBody(fakeUserToken, 0), 0o644)
		checkClass(t, join(), "pair refused")
	}
	write(`{}`, 0o600)
	checkClass(t, join(), "pair refused")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	checkClass(t, join(), "pair refused")

	write(pairBody(fakeUserToken, 0), 0o600)
	b.lb.answers[stepLB] = []fakeAnswer{refusedJoin}
	before := len(b.joins())
	checkClass(t, join(), "pair refused")
	if n := len(b.joins()) - before; n != 2 {
		t.Errorf("%d joins with a refused file pair", n)
	}
	if n := b.asked(); n != 0 {
		t.Errorf("%d asks with a file", n)
	}
}

func TestPairURLMustBeHTTPSAndTheKeyMustBeSet(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 0))
	_, err := b.issue(auth.HostPair{URL: "http://coord.example.test/api/v1/agent/olcrtc/bitrix24/pair"})
	checkClass(t, err, "pair refused")
	t.Setenv(PairKeyEnv, "")
	_, err = b.join()
	checkClass(t, err, "pair refused")
	if b.asked() != 0 || len(b.joins()) != 0 {
		t.Errorf("%d asks, %d joins", b.asked(), len(b.joins()))
	}
}

func TestHostErrorsNameNothing(t *testing.T) {
	secrets := []string{fakePairKey, "eyJ", fakePairHost, "acme", fakeAlias}
	b := newBed(t, fakeAnswer{status: http.StatusForbidden, body: fakePairKey})
	_, err := b.join()
	checkNamesNothing(t, err, secrets...)

	b = newBed(t, pairAnswer(fakeUserToken, 0))
	b.lb.answers[stepLB] = []fakeAnswer{{status: http.StatusForbidden, body: fakeCallToken + " " + fakeUserToken}}
	_, err = b.join()
	checkNamesNothing(t, err, secrets...)

	b = newBed(t)
	b.p.client = nil
	_, err = b.p.Issue(context.Background(), auth.Config{
		RoomURL: fakeRoomID, Resolver: failingPairLookup{}, HostPair: auth.HostPair{URL: fakePairURL},
	})
	checkNamesNothing(t, err, secrets...)
	var dns *net.DNSError
	if !errors.As(err, &dns) {
		t.Errorf("chain lost: %v", err)
	}
}

type failingPairLookup struct{}

func (failingPairLookup) LookupIP(context.Context, string, string) ([]net.IP, error) {
	return nil, &net.DNSError{Err: "no such host", Name: fakePairHost, IsNotFound: true}
}

func TestReuseIsTheAnswersValue(t *testing.T) {
	fixed := regexp.MustCompile(`43200|43_200|12 \* time\.Hour`)
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatal(files, err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if found := fixed.Find(src); found != nil {
			t.Errorf("%s holds a reuse window of its own: %s", name, found)
		}
	}
}

// ai-generated: this test. A refused pair is dropped; the time the platform
// asked to be left alone for is not.
func TestADroppedPairKeepsTheQuietTime(t *testing.T) {
	b := newBed(t, pairAnswer(fakeUserToken, 0))
	b.mustJoin()
	b.answer(fakeAnswer{status: http.StatusServiceUnavailable, header: map[string]string{"Retry-After": "30"}})
	b.lb.queue(stepLB, refusedJoin)
	_, err := b.join()
	checkClass(t, err, "unreachable")
	if n := b.asked(); n != 2 {
		t.Fatalf("%d asks, one was inside the quiet time", n)
	}
}
