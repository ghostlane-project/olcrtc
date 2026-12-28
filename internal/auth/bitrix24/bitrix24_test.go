package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
	"github.com/openlibrecommunity/olcrtc/internal/names"
)

const (
	fakePortal     = "acme.bitrix24.ru"
	fakeAlias      = "abcd1234"
	fakeRoomID     = "acme.bitrix24.ru/abcd1234"
	fakeChat       = "9301357"
	fakeConference = "86420975"
	fakeSess       = "0123456789abcdef0123456789abcdef"
	fakeCSRF       = "fedcba9876543210fedcba9876543210"
	fakeCallToken  = "eyJhbGciOiJIUzI1NiJ9.eyJjYWxsIjoxfQ.Y2FsbC1zaWc"
	fakeGuestToken = "eyJhbGciOiJIUzI1NiJ9.eyJndWVzdCI6MX0.Z3Vlc3Qtc2ln"
	fakeRoomData   = "cm9vbS1kYXRhLWV4YW1wbGU"
	fakeMediaURL   = "wss://media.example.test/rtc"
	fakeHash       = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"
	fakeCallUUID   = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"

	stepGet  = "page"
	stepReg  = "register"
	stepCall = "tryJoinCall"
	stepLB   = "slb"
)

const fakePageBody = `<!doctype html><script>
BX.message({"bitrix_sessid":"0123456789abcdef0123456789abcdef"});
new BX.Call.Application({conferenceId: '86420975', chatId: '9301357', alias: 'abcd1234'});
</script>`

// fakeAnswer is what one step answers.
type fakeAnswer struct {
	status int // 0 = 200
	body   string
	header map[string]string
	// stall sends the start of the body and then nothing; drip sends it in
	// that many pieces, a pause before each; cut sends half of it and closes
	// the connection.
	stall bool
	drip  int
	cut   bool
}

// goodAnswers is a conference with a host in its call.
func goodAnswers() map[string]fakeAnswer {
	return map[string]fakeAnswer{
		stepGet: {body: fakePageBody, header: map[string]string{"Set-Cookie": "PORTAL_SID=p1; Path=/"}},
		stepReg: {
			body:   `{"result":{"userToken":"` + fakeGuestToken + `"}}`,
			header: map[string]string{"Set-Cookie": "BITRIX_CALL_HASH=" + fakeHash + "; Path=/"},
		},
		stepCall: {body: `{"status":"success","data":{"success":true,"call":{"UUID":"` + fakeCallUUID +
			`"},"callToken":"` + fakeCallToken + `"},"errors":[]}`},
		stepLB: {body: `{"result":{"roomData":"` + fakeRoomData + `","mediaServerUrl":"` + fakeMediaURL + `"}}`},
	}
}

// seen is one request as it arrived.
type seen struct {
	step, method, host, path, query, body string
	header                                http.Header
	from                                  string
}

type fake struct {
	srv     *httptest.Server
	mu      sync.Mutex
	calls   []seen
	answers map[string][]fakeAnswer // per step; the last one repeats
}

func newFake(t *testing.T, change map[string]fakeAnswer) *fake {
	t.Helper()
	f := &fake{answers: map[string][]fakeAnswer{}}
	for step, a := range goodAnswers() {
		f.answers[step] = []fakeAnswer{a}
	}
	for step, a := range change {
		f.answers[step] = []fakeAnswer{a}
	}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func stepOf(path string) string {
	switch {
	case strings.HasPrefix(path, "/video/"):
		return stepGet
	case path == "/rest/call.user.register.json":
		return stepReg
	case path == "/bitrix/services/main/ajax.php":
		return stepCall
	case path == "/v2/join":
		return stepLB
	}
	return "other"
}

func (f *fake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	step := stepOf(r.URL.Path)
	f.mu.Lock()
	f.calls = append(f.calls, seen{
		step: step, method: r.Method, host: r.Host, path: r.URL.Path,
		query: r.URL.RawQuery, body: string(body), header: r.Header.Clone(), from: r.RemoteAddr,
	})
	var a fakeAnswer
	if q := f.answers[step]; len(q) > 0 {
		a = q[0]
		if len(q) > 1 {
			f.answers[step] = q[1:]
		}
	}
	f.mu.Unlock()
	for k, v := range a.header {
		w.Header().Set(k, v)
	}
	if a.status != 0 {
		w.WriteHeader(a.status)
	}
	f.write(w, r, a)
}

const dripPause = 100 * time.Millisecond

func (f *fake) write(w http.ResponseWriter, r *http.Request, a fakeAnswer) {
	flush := func() {
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}
	switch {
	case a.stall:
		_, _ = w.Write([]byte(a.body[:20]))
		flush()
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	case a.cut:
		w.Header().Set("Content-Length", strconv.Itoa(len(a.body)))
		_, _ = w.Write([]byte(a.body[:len(a.body)/2]))
	case a.drip > 0:
		size := len(a.body)/a.drip + 1
		for rest := a.body; rest != ""; {
			time.Sleep(dripPause)
			n := min(size, len(rest))
			_, _ = w.Write([]byte(rest[:n]))
			flush()
			rest = rest[n:]
		}
	default:
		_, _ = w.Write([]byte(a.body))
	}
}

func (f *fake) queue(step string, a ...fakeAnswer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answers[step] = a
}

func (f *fake) requests(step string) []seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []seen
	for _, c := range f.calls {
		if step == "" || c.step == step {
			out = append(out, c)
		}
	}
	return out
}

// dialingClient is a client that reaches addr whatever host it is asked for.
func dialingClient(addr string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the fake's own certificate
		DisableKeepAlives: true,
	}}
}

func (f *fake) provider() *Provider {
	p := New()
	p.client = dialingClient(f.srv.Listener.Addr().String())
	waits(p) // a wait for the host takes no time in a test
	return p
}

func issue(t *testing.T, p *Provider, room string) (auth.Credentials, error) {
	t.Helper()
	return p.Issue(context.Background(), auth.Config{RoomURL: room, Name: "Guest"})
}

func TestParseRoomShapes(t *testing.T) {
	for _, row := range roomRows {
		got, err := ParseRoom(row.In)
		if row.Portal != "" {
			if err != nil || got != (Room{Portal: row.Portal, Alias: row.Alias}) {
				t.Errorf("ParseRoom(%q) = %+v, %v", row.In, got, err)
			}
			continue
		}
		want := ErrInvalidRoom
		if row.In == "" {
			want = auth.ErrRoomIDRequired
		}
		if !errors.Is(err, want) {
			t.Errorf("ParseRoom(%q) error = %v, want %v", row.In, err, want)
			continue
		}
		if strings.Contains(err.Error(), "acme") || strings.Contains(err.Error(), fakeAlias) {
			t.Errorf("ParseRoom(%q) refusal quotes the input: %v", row.In, err)
		}
	}
	r := Room{Portal: fakePortal, Alias: fakeAlias}
	if r.ID() != fakeRoomID || r.Origin() != "https://"+fakePortal {
		t.Errorf("ID, Origin = %q, %q", r.ID(), r.Origin())
	}
}

func TestProviderNamesItsEngine(t *testing.T) {
	p := New()
	if p.Engine() != "bitrix24" || p.DefaultServiceURL() != "" {
		t.Errorf("Engine, DefaultServiceURL = %q, %q", p.Engine(), p.DefaultServiceURL())
	}
}

func checkCreds(t *testing.T, got auth.Credentials, role string) {
	t.Helper()
	if got.URL != fakeMediaURL || got.Token != fakeRoomData {
		t.Errorf("URL, Token = %q, %q", got.URL, got.Token)
	}
	want := map[string]string{"origin": "https://" + fakePortal, "role": role, "room": fakeRoomID}
	for k, v := range want {
		if got.Extra[k] != v {
			t.Errorf("Extra[%q] = %q, want %q", k, got.Extra[k], v)
		}
	}
}

func TestGuestIssueRunsTheFourCalls(t *testing.T) {
	f := newFake(t, nil)
	creds, err := issue(t, f.provider(), "https://"+fakePortal+"/video/"+fakeAlias)
	if err != nil {
		t.Fatal(err)
	}
	checkCreds(t, creds, RoleGuest)

	calls := f.requests("")
	order := make([]string, 0, len(calls))
	for _, c := range calls {
		order = append(order, c.step)
	}
	if got := strings.Join(order, " "); got != "page register tryJoinCall slb" {
		t.Fatalf("order = %q", got)
	}
	page, reg, call, lb := calls[0], calls[1], calls[2], calls[3]
	if page.method != http.MethodGet || page.path != "/video/"+fakeAlias || page.host != fakePortal {
		t.Errorf("page = %s %s%s", page.method, page.host, page.path)
	}
	if want := registerForm(fakePage(), "", "Guest"); reg.body != want {
		t.Errorf("register form = %q, want %q", reg.body, want)
	}
	if call.query != joinQuery(fakeSess) || call.body != joinForm(fakeChat, fakeSess) ||
		call.header.Get("X-Bitrix-Csrf-Token") != fakeSess {
		t.Errorf("tryJoinCall = ?%s %q %q", call.query, call.body, call.header.Get("X-Bitrix-Csrf-Token"))
	}
	for _, c := range []seen{reg, call} {
		if !strings.Contains(c.header.Get("Cookie"), "PORTAL_SID=p1") || c.method != http.MethodPost {
			t.Errorf("%s: method %s, cookie %q", c.step, c.method, c.header.Get("Cookie"))
		}
		if c.header.Get("Content-Type") != "application/x-www-form-urlencoded" {
			t.Errorf("%s: content type %q", c.step, c.header.Get("Content-Type"))
		}
	}
	checkBalancer(t, lb, "false", guestBody(instanceID, fakeCallUUID))
	for _, c := range calls {
		if c.header.Get("User-Agent") != UserAgent || c.header.Get("Origin") != "https://"+fakePortal {
			t.Errorf("%s: browser headers %v", c.step, c.header)
		}
	}
}

func checkBalancer(t *testing.T, lb seen, mustCreate, body string) {
	t.Helper()
	if lb.host != "slb.bitrix24.tech" || lb.query != "mustCreate="+mustCreate || lb.method != http.MethodPost {
		t.Errorf("load balancer = %s %s?%s", lb.method, lb.host, lb.query)
	}
	if lb.header.Get("Cookie") != "" || lb.header.Get("Content-Type") != "text/plain;charset=UTF-8" {
		t.Errorf("load balancer headers %v", lb.header)
	}
	if lb.body != body {
		t.Errorf("load balancer body = %s, want %s", lb.body, body)
	}
}

func TestTheGuestHashIsOneTunnels(t *testing.T) {
	f := newFake(t, nil)
	p := f.provider()
	rows := []struct{ room, name, hash string }{
		{fakeRoomID, "Ann", ""},
		{fakeRoomID, "Ann", fakeHash},
		{fakeRoomID, "Bob", ""},
		{fakePortal + "/wxyz5678", "Ann", ""},
	}
	for _, row := range rows {
		if _, err := p.Issue(context.Background(), auth.Config{RoomURL: row.room, Name: row.name}); err != nil {
			t.Fatal(err)
		}
	}
	regs := f.requests(stepReg)
	for i, row := range rows {
		if !strings.Contains(regs[i].body, "&user_hash="+row.hash+"&") {
			t.Errorf("register %d = %q, want user_hash %q", i, regs[i].body, row.hash)
		}
	}
}

func hasDigit(s string) bool { return strings.IndexFunc(s, unicode.IsDigit) >= 0 }

func TestAGuestNameHoldsNoDigit(t *testing.T) {
	if got := guestName("Pixel 8"); got != "Pixel" {
		t.Errorf("guestName(Pixel 8) = %q", got)
	}
	if got := guestName("42"); got == "" || hasDigit(got) {
		t.Errorf("guestName(42) = %q", got)
	}
	if got := guestName(strings.Repeat("a", 100)); len(got) != maxNameRunes {
		t.Errorf("long name has %d runes", len(got))
	}
	for range 100 {
		if n := names.Generate(); hasDigit(n) {
			t.Fatalf("generated name %q holds a digit", n)
		}
	}
	f := newFake(t, nil)
	_, err := f.provider().Issue(context.Background(), auth.Config{RoomURL: fakeRoomID, Name: "Pixel 8"})
	if err != nil {
		t.Fatal(err)
	}
	if body := f.requests(stepReg)[0].body; !strings.HasSuffix(body, "&name=Pixel") {
		t.Errorf("register = %q", body)
	}
}

func TestACSRFRefusalIsRetriedOnce(t *testing.T) {
	refusal := fakeAnswer{status: http.StatusUnauthorized, body: `{"status":"error","data":null,"errors":[` +
		`{"code":"invalid_csrf","customData":{"csrf":"` + fakeCSRF + `"}}]}`}
	f := newFake(t, nil)
	f.answers[stepCall] = []fakeAnswer{refusal, goodAnswers()[stepCall]}
	if _, err := issue(t, f.provider(), fakeRoomID); err != nil {
		t.Fatal(err)
	}
	calls := f.requests(stepCall)
	if len(calls) != 2 {
		t.Fatalf("%d tryJoinCall requests", len(calls))
	}
	if calls[1].query != joinQuery(fakeCSRF) || calls[1].body != joinForm(fakeChat, fakeCSRF) ||
		calls[1].header.Get("X-Bitrix-Csrf-Token") != fakeCSRF {
		t.Errorf("retry = ?%s %q", calls[1].query, calls[1].body)
	}

	f = newFake(t, map[string]fakeAnswer{stepCall: refusal})
	_, err := issue(t, f.provider(), fakeRoomID)
	if !errors.Is(err, ErrUnreachable) {
		t.Errorf("second refusal = %v", err)
	}
	if n := len(f.requests(stepCall)); n > 3 || n < 2 {
		t.Errorf("%d tryJoinCall requests", n)
	}
}

var classes = map[string]error{
	"conference gone": ErrConferenceGone,
	"no host":         ErrNoHost,
	"pair refused":    ErrPairRefused,
	"unreachable":     ErrUnreachable,
}

func checkClass(t *testing.T, err error, want string) {
	t.Helper()
	for name, class := range classes {
		if errors.Is(err, class) != (name == want) {
			t.Errorf("errors.Is(%v, %s) = %v, want class %s", err, name, name != want, want)
		}
	}
}

func TestGuestFailuresSortIntoClasses(t *testing.T) {
	for _, row := range guestFailures {
		t.Run(row.Name, func(t *testing.T) {
			f := newFake(t, map[string]fakeAnswer{row.Step: row.answer()})
			_, err := issue(t, f.provider(), fakeRoomID)
			checkClass(t, err, row.Class)
			if row.Status == http.StatusFound && len(f.requests("")) != 1 {
				t.Errorf("the redirect was followed: %d requests", len(f.requests("")))
			}
		})
	}
	t.Run("a closed server", func(t *testing.T) {
		f := newFake(t, nil)
		p := f.provider()
		f.srv.Close()
		_, err := issue(t, p, fakeRoomID)
		checkClass(t, err, "unreachable")
	})
}

type failingLookup struct{}

func (failingLookup) LookupIP(context.Context, string, string) ([]net.IP, error) {
	return nil, &net.DNSError{Err: "no such host", Name: fakePortal, IsNotFound: true}
}

func checkNamesNothing(t *testing.T, err error, secrets ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	for _, s := range secrets {
		if strings.Contains(err.Error(), s) {
			t.Errorf("error %q holds %q", err, s)
		}
	}
}

func TestErrorsNameNothing(t *testing.T) {
	secrets := []string{"acme", fakeAlias, fakeChat, fakeConference, "eyJ", "cm9vbS1kYXRh", "0123456789abcdef"}

	_, err := New().Issue(context.Background(), auth.Config{RoomURL: fakeRoomID, Resolver: failingLookup{}})
	checkNamesNothing(t, err, secrets...)
	var dns *net.DNSError
	if !errors.As(err, &dns) || !errors.Is(err, ErrUnreachable) {
		t.Errorf("chain lost: %v", err)
	}

	f := newFake(t, map[string]fakeAnswer{stepReg: {
		status: http.StatusForbidden,
		body:   fakeChat + " " + fakeGuestToken + ` {"roomData":"` + fakeRoomData + `"}`,
	}})
	_, err = issue(t, f.provider(), fakeRoomID)
	checkNamesNothing(t, err, secrets...)
}
