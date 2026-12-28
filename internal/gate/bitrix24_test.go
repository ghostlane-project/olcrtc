package gate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	authBitrix24 "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
)

// ai-generated: whole file, the bitrix24 leg of the gate: its plan, its
// minter against a fake portal and its cells.

// Made-up values only.
const (
	fakeBitrix        = "https://acme.bitrix24.ru/video/abcd1234"
	fakeSession       = "PHPSESSID=fake-session-0001"
	fakeStored        = "fake-stored-login-0001"
	fakeSessid        = "0123456789abcdef0123456789abcdef"
	fakeRenewed       = "fedcba9876543210fedcba9876543210"
	fakeChat          = "9301357"
	fakeCallToken     = "eyJhbGciOiJIUzI1NiJ9.eyJjYWxsIjoxfQ.Y2FsbC1zaWc"
	fakeUserToken     = "eyJhbGciOiJIUzI1NiJ9.eyJ1c2VyIjoxfQ.dXNlci1zaWc"
	fakeGuestPageBody = "BX.ready(function(){ new X({ conferenceId: '86420975', chatId: '" + fakeChat +
		"', alias: 'abcd1234' }) });"
)

var bitrixPair = Pair{providerBitrix24, transportData}

func bitrixTarget(t *testing.T, rooms ...string) *LocalTarget {
	t.Helper()
	lt, err := NewLocalTarget(LocalOptions{
		WorkDir: t.TempDir(), Providers: []string{"bitrix24"}, Transports: []string{"datachannel"},
		Bitrix24Rooms: rooms, Bitrix24Session: fakeSession,
	})
	if err != nil {
		t.Fatal(err)
	}
	return lt
}

func TestBitrix24CarriesTheDataChannelAndTakesItsRoomFromThePool(t *testing.T) {
	second := "https://acme-2.bitrix24.ru/video/wxyz5678"
	lt := bitrixTarget(t, fakeBitrix, second)
	if got := lt.Pairs(); !slices.Equal(got, []Pair{bitrixPair}) {
		t.Fatalf("Pairs = %v, want bitrix24/datachannel alone", got)
	}
	lt.opts.RunNumber = 1
	room, err := lt.room(context.Background(), "bitrix24")
	if err != nil || room != second {
		t.Fatalf("room = %q %v, want the pool entry of the run, as given", room, err)
	}
	for _, transport := range []string{"videochannel", "seichannel", "vp8channel"} {
		_, err := NewLocalTarget(LocalOptions{
			WorkDir: t.TempDir(), Providers: []string{"bitrix24"}, Transports: []string{transport},
		})
		if !errors.Is(err, ErrLocalOptions) {
			t.Errorf("bitrix24 with %s: err = %v, want a plan refused", transport, err)
		}
	}
}

func TestAnEmptyBitrix24PoolFailsThePair(t *testing.T) {
	_, err := bitrixTarget(t).room(context.Background(), "bitrix24")
	if !errors.Is(err, ErrPoolRoom) || !strings.HasPrefix(err.Error(), "bitrix24:") {
		t.Fatalf("an empty pool: err = %v, want %v under the provider's name", err, ErrPoolRoom)
	}
}

func TestTheBitrix24PairRunsTheLoadCells(t *testing.T) {
	if !loadPair(bitrixTarget(t, fakeBitrix), bitrixPair, mobileFlavour) {
		t.Fatal("bitrix24/datachannel does not run S1-S5 and S7 with the mobile flavour")
	}
}

// The service's turns: address is no relay (measured 12-24), so there is no
// TURN over TLS on 443 to force a client onto.
func TestS8DoesNotApplyToBitrix24(t *testing.T) {
	if relayPath(bitrixTarget(t, fakeBitrix), bitrixPair, cliFlavour) {
		t.Error("S8 applies to bitrix24/datachannel")
	}
}

func TestBitrix24IsInTheDefaultWalk(t *testing.T) {
	if !slices.Contains(localProviders(), "bitrix24") {
		t.Fatalf("default walk %v lacks bitrix24", localProviders())
	}
}

func TestTheServerConfigNamesThePairFile(t *testing.T) {
	ep := Endpoint{Provider: "bitrix24", Transport: "datachannel", Room: fakeBitrix, Key: "k",
		DNS: "8.8.8.8:53", PairFile: "/x/pair.json"}
	want := `auth: { provider: bitrix24, pair_file: "/x/pair.json" }`
	if got := RenderServerConfig(ep, ""); !strings.Contains(got, want+"\n") {
		t.Fatalf("server config:\n%s\nwant the line %s", got, want)
	}
	got := RenderClientConfig(ep, 1080)
	if !strings.Contains(got, "auth: { provider: bitrix24 }\n") || strings.Contains(got, "pair_") {
		t.Fatalf("the client's config:\n%s", got)
	}
}

// fakePortal serves the guest page, the signed-in page and getCallToken.
type fakePortal struct {
	srv *httptest.Server
	// refuse answers every getCallToken with this status, when not zero.
	refuse int
	// stalls is how many page requests stop part of the way.
	stalls atomic.Int32
	// lapsed says the session's PHP part has run out: the portal signs its
	// user in by the stored login, and a request that does not bring the
	// session the portal has just started gets another one.
	lapsed bool

	mu     sync.Mutex
	starts int // sessions started while lapsed
	mints  int
	seen   []string // the CSRF header of each getCallToken
	broken []string // requests that are not what the portal expects
}

func startPortal(t *testing.T) *fakePortal {
	t.Helper()
	f := &fakePortal{}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakePortal) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && f.stalls.Add(-1) >= 0 {
		_, _ = io.WriteString(w, fakeGuestPageBody[:8])
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lapsed {
		f.serveLapsed(w, r)
		return
	}
	cookie := r.Header.Get("Cookie")
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/video/abcd1234":
		_, _ = io.WriteString(w, fakeGuestPageBody)
		if cookie == fakeSession {
			_, _ = io.WriteString(w, `{"bitrix_sessid":"`+fakeSessid+`"}`)
		}
	case r.Method == http.MethodPost && r.URL.Path == "/bitrix/services/main/ajax.php":
		f.token(w, r, cookie)
	default:
		f.broken = append(f.broken, r.Method+" "+r.URL.Path)
		w.WriteHeader(http.StatusTeapot)
	}
}

// serveLapsed is the portal once the PHP part of the session has run out, as
// measured on 2026-12-27: the stored login signs in every request, and only a
// request with the cookie of a started session stays in it.
func (f *fakePortal) serveLapsed(w http.ResponseWriter, r *http.Request) {
	own := func(name string) string {
		if c, err := r.Cookie(name); err == nil {
			return c.Value
		}
		return ""
	}
	start := func(kind string) string {
		f.starts++
		id := fmt.Sprintf("fake-%s-%04d", kind, f.starts)
		http.SetCookie(w, &http.Cookie{
			Name: "PHPSESSID", Value: id, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
		})
		return id
	}
	page := r.Method == http.MethodGet && r.URL.Path == "/video/abcd1234"
	if page && r.Header.Get("Cookie") == "" { // a guest, with a session of a guest's own
		start("guest")
		_, _ = io.WriteString(w, fakeGuestPageBody)
		return
	}
	id := own("PHPSESSID")
	if strings.HasPrefix(id, "fake-guest-") || own("BITRIX_SM_UIDH") != fakeStored {
		f.broken = append(f.broken, r.Method+" "+r.URL.Path+" with the guest's session or no stored login")
	}
	if !strings.HasPrefix(id, "fake-signed-") {
		id = start("signed")
	}
	csrf := strings.Repeat(id[len(id)-4:], 8)
	switch {
	case page:
		_, _ = io.WriteString(w, fakeGuestPageBody+`{"bitrix_sessid":"`+csrf+`"}`)
	case r.Header.Get("X-Bitrix-Csrf-Token") != csrf || r.PostFormValue("sessid") != csrf:
		_, _ = io.WriteString(w, `{"status":"error","errors":[{"code":"invalid_csrf",`+
			`"customData":{"csrf":"`+csrf+`"}}]}`)
	default:
		f.mints++
		_, _ = io.WriteString(w, `{"status":"success","data":{"callToken":"`+fakeCallToken+
			`","userToken":"`+fakeUserToken+`"}}`)
	}
}

func (f *fakePortal) token(w http.ResponseWriter, r *http.Request, cookie string) {
	csrf := r.Header.Get("X-Bitrix-Csrf-Token")
	f.seen = append(f.seen, csrf)
	if r.URL.Query().Get("action") != "call.Call.getCallToken" || r.URL.Query().Get("sessid") != csrf ||
		r.PostFormValue("chatId") != fakeChat || r.PostFormValue("sessid") != csrf || cookie != fakeSession ||
		r.Header.Get("User-Agent") != authBitrix24.UserAgent {
		f.broken = append(f.broken, "getCallToken "+r.URL.RawQuery)
	}
	switch {
	case f.refuse != 0:
		w.WriteHeader(f.refuse)
	case csrf == fakeSessid:
		_, _ = io.WriteString(w, `{"status":"error","errors":[{"code":"invalid_csrf",`+
			`"customData":{"csrf":"`+fakeRenewed+`"}}]}`)
	default:
		f.mints++
		_, _ = io.WriteString(w, `{"status":"success","data":{"callToken":"`+fakeCallToken+
			`","userToken":"`+fakeUserToken+`"}}`)
	}
}

func (f *fakePortal) check(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.broken) > 0 {
		t.Errorf("the portal got %q", f.broken)
	}
}

// client reaches the fake under any portal's name.
func (f *fakePortal) client(t *testing.T) *http.Client {
	t.Helper()
	base, ok := f.srv.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("the test server's client has no http.Transport")
	}
	tr := base.Clone()
	tr.TLSClientConfig.ServerName = "example.com" // the name its certificate is for
	tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, f.srv.Listener.Addr().String())
	}
	return &http.Client{Transport: tr}
}

func readPairJSON(t *testing.T, path string) authBitrix24.Pair {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the pair file: %v %v, want 0600", info, err)
	}
	var pair authBitrix24.Pair
	if err := json.Unmarshal([]byte(readTargetFile(t, path)), &pair); err != nil {
		t.Fatal(err)
	}
	return pair
}

func TestMintWritesAPrivatePairFile(t *testing.T) {
	portal := startPortal(t)
	room, err := authBitrix24.ParseRoom(fakeBitrix)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := mintPair(context.Background(), portal.client(t), room, fakeSession)
	if err != nil {
		t.Fatal(err)
	}
	// A file left wider by an earlier run is not written into as it is.
	path := filepath.Join(t.TempDir(), "pair.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil { //nolint:gosec // the point: a wider file
		t.Fatal(err)
	}
	if err := writePairFile(path, pair); err != nil {
		t.Fatal(err)
	}
	want := authBitrix24.Pair{CallToken: fakeCallToken, UserToken: fakeUserToken}
	if got := readPairJSON(t, path); got != want {
		t.Fatalf("pair file = %+v, want the minted pair with reuse_secs 0", got)
	}
	if !slices.Equal(portal.seen, []string{fakeSessid, fakeRenewed}) {
		t.Fatalf("getCallToken carried %q, want the page's token, then the renewed one", portal.seen)
	}
	portal.check(t)
}

// ai-generated: this test. Some of the portal's addresses stop part of the
// way: the mint asks again instead of failing the whole run.
func TestAMintSurvivesAPageThatStalls(t *testing.T) {
	t.Parallel()
	portal := startPortal(t)
	portal.stalls.Store(1)
	room, err := authBitrix24.ParseRoom(fakeBitrix)
	if err != nil {
		t.Fatal(err)
	}
	m := minter{client: *portal.client(t), room: room, session: fakeSession, stall: 300 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pair, err := m.pair(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pair.CallToken != fakeCallToken || portal.stalls.Load() >= 0 {
		t.Fatalf("pair %+v after %d stalls left", pair, portal.stalls.Load())
	}
	portal.check(t)
}

// ai-generated: this test. The PHP part of a signed-in session runs out within
// a day, the stored login beside it lasts a year: a mint with a secret of last
// week works, because it stays in the session the signed-in page started.
func TestAMintStaysInTheSessionThePageStarted(t *testing.T) {
	room, err := authBitrix24.ParseRoom(fakeBitrix)
	if err != nil {
		t.Fatal(err)
	}
	for name, session := range map[string]string{
		"the stored login alone":         "BITRIX_SM_UIDH=" + fakeStored,
		"beside a session that has died": fakeSession + "; BITRIX_SM_UIDH=" + fakeStored,
	} {
		portal := startPortal(t)
		portal.lapsed = true
		pair, err := mintPair(context.Background(), portal.client(t), room, session)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if pair.CallToken != fakeCallToken || portal.mints != 1 {
			t.Fatalf("%s: pair %+v after %d mints", name, pair, portal.mints)
		}
		if portal.starts != 2 { // the guest's and the signed-in one
			t.Errorf("%s: the portal started %d sessions, want 2", name, portal.starts)
		}
		portal.check(t)
	}
}

func TestARefusedSessionNamesTheSecretNotItsValue(t *testing.T) {
	room, err := authBitrix24.ParseRoom(fakeBitrix)
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		portal := startPortal(t)
		portal.refuse = status
		_, err = mintPair(context.Background(), portal.client(t), room, fakeSession)
		if !errors.Is(err, ErrGateBitrix24Session) {
			t.Fatalf("status %d: err = %v, want %v", status, err, ErrGateBitrix24Session)
		}
		if !strings.Contains(err.Error(), "GATE_BITRIX24_SESSION") || strings.Contains(err.Error(), fakeSession) {
			t.Fatalf("status %d: err = %q, want the secret's name and not its value", status, err)
		}
	}
	// A session the page does not know gets no sessid.
	portal := startPortal(t)
	_, err = mintPair(context.Background(), portal.client(t), room, "PHPSESSID=fake-session-stale")
	if !errors.Is(err, ErrGateBitrix24Session) || strings.Contains(err.Error(), "stale") {
		t.Fatalf("a stale session: err = %v", err)
	}
	if retryable(err) {
		t.Error("a refused session is tried again")
	}
}

func TestAMintThatCannotReachThePortalNamesNothing(t *testing.T) {
	room, err := authBitrix24.ParseRoom(fakeBitrix)
	if err != nil {
		t.Fatal(err)
	}
	down := &http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, &net.DNSError{Err: "no such host", Name: "acme.bitrix24.ru"}
		},
	}}
	_, err = mintPair(context.Background(), down, room, fakeSession)
	var dnsErr *net.DNSError
	if !errors.As(err, &dnsErr) || errors.Is(err, ErrGateBitrix24Session) {
		t.Fatalf("err = %v, want the dial's own error in the chain", err)
	}
	for _, secret := range []string{"acme", "abcd1234", "fake-session"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("err = %q names %q", err, secret)
		}
	}
}

// Open mints before the server starts, hands it the file, and what the server
// writes of the session and the tokens leaves the run scrubbed.
func TestOpenMintsAPairForTheServerAndScrubsIt(t *testing.T) {
	portal := startPortal(t)
	work, dir := t.TempDir(), t.TempDir()
	lt := fakeLocal(t, work, LocalOptions{
		Providers: []string{"bitrix24"}, Transports: []string{"datachannel"},
		Bitrix24Rooms: []string{fakeBitrix}, Bitrix24Session: fakeSession,
	}, `trap 'exit 0' TERM
f=$(sed -n 's/.*pair_file: "\([^"]*\)".*/\1/p' "$1"); cat "$f"; printf '\n'
echo "fake-session-0001"; echo "Link connected"
i=0; while [ "$i" -lt 600 ]; do sleep 0.05; i=$((i+1)); done`)
	lt.portalClient = portal.client(t)
	ep, stop, err := lt.Open(context.Background(), bitrixPair, dir, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	if got := readPairJSON(t, ep.PairFile); got.CallToken != fakeCallToken {
		t.Fatalf("pair = %+v", got)
	}
	info, err := os.Stat(filepath.Dir(ep.PairFile))
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("the pair's directory: %v %v, want 0700", info, err)
	}
	stop()
	kept := readTargetFile(t, filepath.Join(dir, serverLogName))
	for _, secret := range []string{fakeCallToken, fakeUserToken, "fake-session-0001", "acme", "abcd1234"} {
		if strings.Contains(kept, secret) {
			t.Errorf("the kept log holds %q:\n%s", secret, kept)
		}
	}
	if _, err := os.Stat(ep.PairFile); !os.IsNotExist(err) {
		t.Errorf("the pair file is still there: %v", err)
	}
}

func TestSessionSecretsAreTheWholeAndEachLongValue(t *testing.T) {
	got := sessionSecrets("PHPSESSID=fake-session-0001; lang=en; BITRIX_SM_LOGIN=fake-login-01")
	want := []string{"PHPSESSID=fake-session-0001; lang=en; BITRIX_SM_LOGIN=fake-login-01",
		"fake-session-0001", "fake-login-01"}
	if !slices.Equal(got, want) {
		t.Fatalf("sessionSecrets = %q, want %q", got, want)
	}
	if got := sessionSecrets(""); len(got) != 0 {
		t.Fatalf("sessionSecrets of none = %q", got)
	}
}

// ciWorkflow is the CI's workflow file.
func ciWorkflow(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestCIHandsTheBitrix24SecretsToEveryGateStep(t *testing.T) {
	ci := ciWorkflow(t)
	for _, name := range []string{"BITRIX24_ROOMS", "BITRIX24_SESSION", "BITRIX24_GUESTS"} {
		line := "OLCRTC_GATE_" + name + ": ${{ secrets.GATE_" + name + " }}"
		if n := strings.Count(ci, line); n != 3 {
			t.Errorf("ci.yml hands %s to %d gate steps, want 3", name, n)
		}
	}
	for _, name := range []string{"GATE_BITRIX24_ROOMS", "GATE_BITRIX24_SESSION"} {
		if !strings.Contains(ci, "require "+name+" ") {
			t.Errorf("ci.yml does not require %s, and its leg is in the matrix", name)
		}
	}
}

// The mask step is run for real, the other pools unset.
func TestTheBitrix24MaskBlockMasksLinksAndSession(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash on the PATH")
	}
	var wf struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(ciWorkflow(t)), &wf); err != nil {
		t.Fatal(err)
	}
	script := ""
	for _, st := range wf.Jobs["gate-local"].Steps {
		if st.Name == "Mask and require the secrets" {
			script = st.Run
		}
	}
	link := "https://Acme.bitrix24.ru/video/AbCd1234"
	session := "PHPSESSID=fake-session-0001; lang=en; L=fake-login,01"
	cmd := exec.Command(bash, "-c", script)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"),
		"GATE_BITRIX24_ROOMS=" + link + ",", "GATE_BITRIX24_SESSION=" + session,
		"GATE_BITRIX24_GUESTS=fake-guest-01\nfake-guest-02"}
	out, _ := cmd.Output()
	var got []string
	for _, line := range strings.Split(string(out), "\n") {
		if v, ok := strings.CutPrefix(line, "::add-mask::"); ok {
			got = append(got, v)
		}
	}
	slices.Sort(got)
	got = slices.Compact(got)
	want := []string{link, "Acme.bitrix24.ru", "acme.bitrix24.ru", "Acme", "acme", "AbCd1234", "abcd1234",
		session, "fake-session-0001", "fake-login,01", "fake-guest-01", "fake-guest-02"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the block masks %q, want %q", got, want)
	}
}

// ai-generated: the rest of the file, S9 (a host that leaves and returns) and
// S10 (ten guests).

func TestS9AndS10ApplyOnlyToTheBitrix24PairInTheCliFlavourOnTheLocalTarget(t *testing.T) {
	local := bitrixTarget(t, fakeBitrix)
	for id, name := range map[string]string{"S9": "host leaves and returns", "S10": "ten guests"} {
		s := scenario(t, id)
		if s.Name != name {
			t.Errorf("%s is named %q, want %q", id, s.Name, name)
		}
		if !s.Applies(local, bitrixPair, cliFlavour) {
			t.Errorf("%s does not apply to bitrix24/datachannel, cli, local", id)
		}
		if s.Applies(local, bitrixPair, mobileFlavour) || s.Applies(local, ktalkPair, cliFlavour) ||
			s.Applies(&LinkTarget{}, bitrixPair, cliFlavour) {
			t.Errorf("%s applies to the mobile flavour, to ktalk or to a link target", id)
		}
	}
	ids := make([]string, 0, 4)
	for _, s := range scenariosFor(local, bitrixPair, cliFlavour) {
		ids = append(ids, s.ID)
	}
	if want := []string{"S0", "S9", "S10"}; !slices.Equal(ids, want) {
		t.Errorf("the cli cells run %q, want %q", ids, want)
	}
	for _, id := range []string{"S9", "S10"} {
		if got := deadlineFor(id); got != 2*cellDeadline {
			t.Errorf("deadline of %s = %s, want %s", id, got, 2*cellDeadline)
		}
	}
}

func TestS9Verdict(t *testing.T) {
	m := func(ok, total, worst float64) Metrics {
		return Metrics{MetricHostReturnOK: ok, MetricHostReturnTotal: total, MetricHostReturnMsMax: worst}
	}
	if f := Evaluate("S9", m(5, 5, 9000), Local); len(f) != 0 {
		t.Fatalf("a good cell fails: %v", f)
	}
	for _, tc := range []struct {
		m    Metrics
		want string
	}{
		{m(4, 5, 9000), "host_return_ok"},
		{m(5, 5, 15001), "host_return_ms_max"},
		{Metrics{MetricHostReturnOK: 5, MetricHostReturnTotal: 5}, "host_return_ms_max not measured"},
	} {
		if f := Evaluate("S9", tc.m, Local); len(f) != 1 || !strings.Contains(f[0], tc.want) {
			t.Errorf("%v: failures = %v, want one naming %s", tc.m, f, tc.want)
		}
	}
}

func TestS10Verdict(t *testing.T) {
	if f := Evaluate("S10", Metrics{MetricGuestsPullOK: 10, MetricGuestsPullTotal: 10}, Local); len(f) != 0 {
		t.Fatalf("a good cell fails: %v", f)
	}
	f := Evaluate("S10", Metrics{MetricGuestsPullOK: 9, MetricGuestsPullTotal: 10}, Local)
	if len(f) != 1 || !strings.Contains(f[0], "guests_pull_ok") {
		t.Fatalf("a guest short: failures = %v", f)
	}
}

// flakyHost answers a pull of the small resource only after fail tries since
// the last restart.
type flakyHost struct {
	mu          sync.Mutex
	fail, tries int
}

func (h *flakyHost) restart() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tries = 0
}

func (h *flakyHost) RoundTrip(*http.Request) (*http.Response, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tries++
	if h.tries <= h.fail {
		return nil, errors.New("no host yet")
	}
	return &http.Response{StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(strings.Repeat("x", smallBytes)))}, nil
}

func TestRunS9RestartsFiveTimes(t *testing.T) {
	host := &flakyHost{fail: 2}
	restarts := 0
	env := &Env{
		Load: LoadURLs{Small: "http://origin.test/small"}, HTTP: &http.Client{Transport: host},
		Logf: t.Logf, retryEvery: time.Millisecond,
		RestartServer: func(context.Context) (time.Time, error) {
			restarts++
			host.restart()
			return time.Now(), nil
		},
	}
	m, err := runS9(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if restarts != 5 || m[MetricHostReturnOK] != 5 || m[MetricHostReturnTotal] != 5 {
		t.Fatalf("restarts %d, metrics %v, want 5 of 5", restarts, m)
	}
	if f := Evaluate("S9", m, Local); len(f) != 0 {
		t.Fatalf("failures = %v", f)
	}
	env.RestartServer = func(context.Context) (time.Time, error) { return time.Time{}, errors.New("no server") }
	m, err = runS9(context.Background(), env)
	if err != nil || m[MetricHostReturnOK] != 0 {
		t.Fatalf("restarts that fail: %v %v, want none returned", m, err)
	}
	if _, ok := m[MetricHostReturnMsMax]; ok {
		t.Error("a time was measured with no host back")
	}
	if _, err := runS9(context.Background(), &Env{}); !errors.Is(err, ErrNoServerRestart) {
		t.Errorf("no restart: err = %v", err)
	}
}

func TestRunS10PullsThroughTenGuests(t *testing.T) {
	env, _ := directEnv(t)
	socks := startFakeSocks(t, nil)
	var names []string
	stopped := 0
	env.ExtraClient = func(_ context.Context, _ Endpoint, name string) (*Tunnel, string, error) {
		names = append(names, name)
		if len(names) == 10 {
			return nil, "", errors.New("the tenth does not come up")
		}
		return &Tunnel{SocksAddr: socks.addr(), Stop: func() { stopped++ }}, "", nil
	}
	m, err := runS10(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if m[MetricGuestsPullOK] != 9 || m[MetricGuestsPullTotal] != 10 || stopped != 9 {
		t.Fatalf("metrics %v, stopped %d, want 9 of 10 and 9 stopped", m, stopped)
	}
	slices.Sort(names)
	if len(slices.Compact(names)) != 10 {
		t.Errorf("the guests are named %q, want ten names", names)
	}
	if _, err := runS10(context.Background(), &Env{}); !errors.Is(err, ErrNoExtraClient) {
		t.Errorf("no extra client: err = %v", err)
	}
}

// S10's guests are clients like the cell's own: no relay hook.
func TestAGuestClientRunsWithoutTheRelayHook(t *testing.T) {
	t.Setenv("OLCRTC_TEST_ICE_RELAY", "turns443")
	work, dir := t.TempDir(), t.TempDir()
	lt := fakeLocal(t, work, LocalOptions{
		Providers: []string{"bitrix24"}, Transports: []string{"datachannel"}, Bitrix24Rooms: []string{fakeBitrix},
	}, `trap 'exit 0' TERM
echo "hook [$OLCRTC_TEST_ICE_RELAY]"; echo "SOCKS5 server listening on 127.0.0.1:1"
i=0; while [ "$i" -lt 600 ]; do sleep 0.05; i=$((i+1)); done`)
	ep := Endpoint{Provider: "bitrix24", Transport: "datachannel", Room: fakeBitrix,
		Key: strings.Repeat("ab", 32), DNS: "8.8.8.8:53"}
	tun, rawLog, err := lt.startChildClient(context.Background(), ep, dir, "guest-1", false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tun.Stop)
	if raw := readTargetFile(t, rawLog); !strings.Contains(raw, "hook []") {
		t.Fatalf("the guest's environment:\n%s", raw)
	}
	tun.Stop()
	if kept := readTargetFile(t, filepath.Join(dir, "guest-1.log")); !strings.Contains(kept, "hook []") {
		t.Fatalf("the kept log:\n%s", kept)
	}
}

// mintWatch counts, at each token call, the servers that have left by then.
type mintWatch struct {
	next http.RoundTripper
	log  func() string
	left []int
}

func (w *mintWatch) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost && w.log() != "" {
		raw, err := os.ReadFile(w.log())
		if err != nil {
			return nil, err
		}
		w.left = append(w.left, strings.Count(string(raw), "leaving"))
	}
	return w.next.RoundTrip(r)
}

// A restart stops the server, then mints (a new pair voids the old one), then
// starts a server in the same room on the same log.
func TestARestartedServerHasANewPairInTheSameRoomAndLog(t *testing.T) {
	portal := startPortal(t)
	work, dir := t.TempDir(), t.TempDir()
	lt := fakeLocal(t, work, LocalOptions{
		Providers: []string{"bitrix24"}, Transports: []string{"datachannel"},
		Bitrix24Rooms: []string{fakeBitrix}, Bitrix24Session: fakeSession,
	}, `trap 'echo "leaving"; exit 0' TERM
echo "Link connected"
i=0; while [ "$i" -lt 600 ]; do sleep 0.05; i=$((i+1)); done`)
	client := portal.client(t)
	var serverLog string
	watch := &mintWatch{next: client.Transport, log: func() string { return serverLog }}
	client.Transport = watch
	lt.portalClient = client
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ep, stop, err := lt.Open(ctx, bitrixPair, dir, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	serverLog = ep.ServerLog
	cell, endCell := context.WithCancel(ctx)
	linked, err := lt.restartServer(cell, ep)
	if err != nil {
		t.Fatal(err)
	}
	endCell() // the new server outlives the cell that started it
	time.Sleep(200 * time.Millisecond)
	raw := readTargetFile(t, ep.ServerLog)
	if linked.IsZero() || strings.Count(raw, "Link connected") != 2 || strings.Count(raw, "leaving") != 1 {
		t.Fatalf("linked %v, log:\n%s", linked, raw)
	}
	// Two token calls a mint: the first is answered invalid_csrf.
	if portal.mints != 2 || !slices.Equal(watch.left, []int{1, 1}) {
		t.Fatalf("mints %d, servers gone at each token call %v, want the second mint after the stop",
			portal.mints, watch.left)
	}
	stop()
	kept := readTargetFile(t, filepath.Join(dir, serverLogName))
	if strings.Count(kept, "leaving") != 2 {
		t.Errorf("the kept log:\n%s", kept)
	}
	if _, err := lt.restartServer(context.Background(), ep); err == nil {
		t.Error("a stopped pair's server was started again")
	}
}

// Each client of a run comes back as a guest of its own, and no two children
// share one: two links under one guest put each other out of the call.
func TestEachClientComesBackAsItsOwnGuest(t *testing.T) {
	t.Setenv(authBitrix24.GuestFileEnv, "/elsewhere")
	pool := make([]string, 6)
	for i := range pool {
		pool[i] = fmt.Sprintf("guest-hash-%d", i)
	}
	work, dir := t.TempDir(), t.TempDir()
	lt := fakeLocal(t, work, LocalOptions{
		Providers: []string{"bitrix24"}, Transports: []string{"datachannel"}, Bitrix24Rooms: []string{fakeBitrix},
		Bitrix24Guests: pool,
	}, `trap 'exit 0' TERM
echo "guests [$OLCRTC_BITRIX24_GUEST_FILE] $(cat "$OLCRTC_BITRIX24_GUEST_FILE" 2>/dev/null)"
echo "SOCKS5 server listening on 127.0.0.1:1"
i=0; while [ "$i" -lt 600 ]; do sleep 0.05; i=$((i+1)); done`)
	ep := Endpoint{Provider: "bitrix24", Transport: "datachannel", Room: fakeBitrix,
		Key: strings.Repeat("ab", 32), DNS: "8.8.8.8:53"}
	for _, row := range []struct{ name, want string }{
		{"relay", pool[4]}, {"guest-1", pool[5]}, {"relay", pool[4]}, {"guest-2", ""},
	} {
		tun, rawLog, err := lt.startChildClient(context.Background(), ep, dir, row.name, false)
		if err != nil {
			t.Fatal(err)
		}
		raw := readTargetFile(t, rawLog)
		tun.Stop()
		for i, hash := range pool {
			if strings.Contains(raw, hash) != (hash == row.want) {
				t.Errorf("%s, guest %d: want %q in\n%s", row.name, i, row.want, raw)
			}
		}
		if row.want == "" && !strings.Contains(raw, "guests []") {
			t.Errorf("%s has a file with no guest left for it:\n%s", row.name, raw)
		}
		if kept := readTargetFile(t, filepath.Join(dir, row.name+".log")); strings.Contains(kept, "guest-hash") {
			t.Errorf("%s: the kept log names a guest:\n%s", row.name, kept)
		}
	}
	if err := lt.ownGuestFile(ep); err != nil {
		t.Fatal(err)
	}
	ownPath := filepath.Join(work, "guests-own.json")
	if got := os.Getenv(authBitrix24.GuestFileEnv); got != ownPath {
		t.Fatalf("the gate's own clients read %q, want %q", got, ownPath)
	}
	own := readTargetFile(t, ownPath)
	for i, hash := range pool {
		if strings.Contains(own, hash) != (i < ownGuests) {
			t.Errorf("the gate's own guests, guest %d:\n%s", i, own)
		}
	}
}
