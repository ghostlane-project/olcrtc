package gate

import (
	"context"
	"encoding/json"
	"errors"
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
	"testing"

	"gopkg.in/yaml.v3"

	authBitrix24 "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
)

// ai-generated: whole file, the bitrix24 leg of the gate: its plan, its
// minter against a fake portal and its cells.

// Made-up values only.
const (
	fakeBitrix        = "https://acme.bitrix24.ru/video/abcd1234"
	fakeSession       = "PHPSESSID=fake-session-0001"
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

func TestS8AppliesToBitrix24InTheCliFlavourOnTheLocalTarget(t *testing.T) {
	local := bitrixTarget(t, fakeBitrix)
	if !relayPath(local, bitrixPair, cliFlavour) {
		t.Error("S8 does not apply to bitrix24/datachannel, cli, local")
	}
	if relayPath(local, bitrixPair, mobileFlavour) || relayPath(&LinkTarget{}, bitrixPair, cliFlavour) {
		t.Error("S8 applies to the mobile flavour or to a link target")
	}
}

func TestBitrix24IsNotInTheDefaultWalk(t *testing.T) {
	if slices.Contains(localProviders(), "bitrix24") {
		t.Fatalf("localProviders = %v, want bitrix24 walked only when named", localProviders())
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

	mu     sync.Mutex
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
	f.mu.Lock()
	defer f.mu.Unlock()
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
	for _, name := range []string{"BITRIX24_ROOMS", "BITRIX24_SESSION"} {
		line := "OLCRTC_GATE_" + name + ": ${{ secrets.GATE_" + name + " }}"
		if n := strings.Count(ci, line); n != 3 {
			t.Errorf("ci.yml hands %s to %d gate steps, want 3", name, n)
		}
	}
	if strings.Contains(ci, "require GATE_BITRIX24") {
		t.Error("ci.yml requires a bitrix24 secret before the leg is in the matrix")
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
		"GATE_BITRIX24_ROOMS=" + link + ",", "GATE_BITRIX24_SESSION=" + session}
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
		session, "fake-session-0001", "fake-login,01"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the block masks %q, want %q", got, want)
	}
}
