package bitrix24

// ai-generated: the whole file.

// No log line, at any level, and no error names the portal, the conference, a
// token, the join data, the pair key or an address. A whole session runs on the
// fakes with verbose logging on, then every failure class.

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/engine"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

const (
	linkURL   = "https://acme.bitrix24.ru/video/abcd1234"
	pairURL   = "https://coord.example.test/api/v1/agent/olcrtc/bitrix24/pair"
	pairKey   = "00112233445566778899aabbccddeeff"
	pageHash  = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"
	callToken = "eyJhbGciOiJIUzI1NiJ9.eyJjYWxsIjoxfQ.Y2FsbC1zaWc"
	userToken = "eyJhbGciOiJIUzI1NiJ9.eyJ1c2VyIjoxfQ.dXNlci1zaWc"
)

var named = []string{
	"acme", "abcd1234", "9301357", "86420975", "770077", "0123456789abcdef0123456789abcdef", "eyJ",
	"cm9vbS1kYXRh", "media.example.test", "coord.example.test", pairKey, "0f0f0f0f", "127.0.0.1",
	"192.0.2.10", "turn.example.test",
}

// service stands for the portal, the load balancer and the platform.
type service struct {
	client *http.Client
	// status overrides the answer of a step.
	status map[string]int
	noCall bool
}

func newService(t *testing.T) *service {
	t.Helper()
	s := &service{status: map[string]int{}}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	addr := srv.Listener.Addr().String()
	s.client = &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the fake's own certificate
		DisableKeepAlives: true,
	}}
	return s
}

func stepName(r *http.Request) string {
	switch {
	case r.Host == "coord.example.test":
		return "pair"
	case strings.HasPrefix(r.URL.Path, "/video/"):
		return "page"
	case strings.HasPrefix(r.URL.Path, "/rest/"):
		return "register"
	case strings.HasPrefix(r.URL.Path, "/bitrix/"):
		return "call"
	default:
		return "balancer"
	}
}

func (s *service) serve(w http.ResponseWriter, r *http.Request) {
	step := stepName(r)
	if status := s.status[step]; status != 0 {
		w.WriteHeader(status)
		return
	}
	var body string
	switch step {
	case "pair":
		body = `{"call_token":"` + callToken + `","user_token":"` + userToken + `","reuse_secs":60}`
	case "page":
		body = `BX.message({"bitrix_sessid":"0123456789abcdef0123456789abcdef"});` +
			`({conferenceId: '86420975', chatId: '9301357', alias: 'abcd1234'})`
	case "register":
		http.SetCookie(w, &http.Cookie{Name: "BITRIX_CALL_HASH", Value: pageHash,
			Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode})
		body = `{"result":{"userToken":"` + userToken + `"}}`
	case "call":
		body = `{"status":"success","data":{"success":true,"call":{"UUID":"bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"},` +
			`"callToken":"` + callToken + `"}}`
		if s.noCall {
			body = `{"status":"success","data":{"success":false}}`
		}
	default:
		identity := guest(0)
		if r.URL.Query().Get("mustCreate") == "true" {
			identity = hostIdentity
		}
		body = `{"result":{"roomData":"` + roomData(identity, "a") + `","mediaServerUrl":"` + fakeMediaURL + `"}}`
	}
	_, _ = io.WriteString(w, body)
}

// issue runs the provider as one side of the conference.
func (s *service) issue(
	ctx context.Context, p *authbx.Provider, source auth.HostPair,
) (engine.Credentials, error) {
	c, err := p.Issue(ctx, auth.Config{RoomURL: linkURL, Name: "Guest", HostPair: source})
	return engine.Credentials{URL: c.URL, Token: c.Token, Extra: c.Extra}, err
}

// captured takes every place a line can go for the test's length.
func captured(t *testing.T) func() string {
	t.Helper()
	out := &lockedBuffer{}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, verbose := os.Stderr, logger.IsVerbose()
	os.Stderr = write
	log.SetOutput(out)
	logger.SetVerbose(true)
	piped := &bytes.Buffer{}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		_, _ = io.Copy(piped, read)
	}()
	done := false
	restore := func() {
		if done {
			return
		}
		done = true
		os.Stderr = stderr
		log.SetOutput(stderr)
		logger.SetVerbose(verbose)
		_ = write.Close()
		<-drained
		_ = read.Close()
	}
	t.Cleanup(restore)
	return func() string {
		restore()
		return out.String() + piped.String()
	}
}

// open is an end on the fake media server with the provider's own credentials.
func open(t *testing.T, f *fakeSFU, s *service, source auth.HostPair) *end {
	t.Helper()
	provider := authbx.NewWithClient(s.client)
	c, err := s.issue(context.Background(), provider, source)
	if err != nil {
		t.Fatal(err)
	}
	e := &end{t: t, data: make(chan got, 64), datagrams: make(chan got, 8)}
	session, err := New(context.Background(), engine.Config{
		URL: c.URL, Token: c.Token, Extra: c.Extra,
		OnPeerData: func(peer string, b []byte) { e.data <- got{peer, bytes.Clone(b)} },
		Refresh:    func(ctx context.Context) (engine.Credentials, error) { return s.issue(ctx, provider, source) },
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Session, _ = session.(*Session)
	e.dialer, e.tune = f.dialer, loopback
	t.Cleanup(func() { _ = e.Close() })
	return e
}

// wholeSession is a host and a guest: join, 64 KiB each way, a rejoin, close.
func wholeSession(t *testing.T) {
	t.Helper()
	f, s := newFakeSFU(t), newService(t)
	f.iceServers(
		map[string]any{"urls": []string{"turn:192.0.2.10:3478?transport=udp"}, "username": "u1", "credential": "c1"},
		map[string]any{"urls": []string{"turns:turn.example.test:443?transport=tcp"}, "username": "u1", "credential": "c1"},
	)
	host := open(t, f, s, auth.HostPair{URL: pairURL})
	host.connect()
	eventually(t, "the channels toward the host", func() bool { return f.subscribed(hostIdentity) })
	g := open(t, f, s, auth.HostPair{})
	g.connect()
	eventually(t, "the channels toward the guest", func() bool { return f.subscribed(guest(0)) })
	for range 4 {
		if err := g.Send(pattern(16<<10, 1)); err != nil {
			t.Fatal(err)
		}
	}
	take(t, host.data, peerName(fakeRoom)("PA_"+guest(0)), 64<<10)
	if err := host.SendTo(peerName(fakeRoom)("PA_"+guest(0)), []byte("back")); err != nil {
		t.Fatal(err)
	}
	take(t, g.data, peerName(fakeRoom)("PA_"+hostIdentity), 4)
	host.watch()
	host.Reconnect("forced")
	within(t, 10*time.Second, "a rejoin", func() bool {
		return f.joined(hostIdentity) == 2 && f.subscribed(hostIdentity)
	})
	// Long enough for ICE to have said what it thinks of the servers.
	time.Sleep(time.Second)
	_ = g.Close()
	_ = host.Close()
}

type failure struct {
	name string
	run  func(t *testing.T) error
}

func issueFailure(source auth.HostPair, set func(*service)) func(*testing.T) error {
	return func(t *testing.T) error {
		t.Helper()
		s := newService(t)
		set(s)
		_, err := s.issue(context.Background(), authbx.NewWithClient(s.client), source)
		return err
	}
}

func connectFailure(set func(*fakeSFU, *end)) func(*testing.T) error {
	return func(t *testing.T) error {
		t.Helper()
		f, s := newFakeSFU(t), newService(t)
		e := open(t, f, s, auth.HostPair{URL: pairURL})
		set(f, e)
		return e.Connect(context.Background())
	}
}

func failures() []failure {
	return []failure{
		{"page 404", issueFailure(auth.HostPair{}, func(s *service) { s.status["page"] = 404 })},
		{"no host", func(t *testing.T) error {
			t.Helper()
			s := newService(t)
			s.noCall = true
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := s.issue(ctx, authbx.NewWithClient(s.client), auth.HostPair{})
			return err
		}},
		{"the balancer's 403", issueFailure(auth.HostPair{URL: pairURL},
			func(s *service) { s.status["balancer"] = 403 })},
		{"the coordinator's 503", issueFailure(auth.HostPair{URL: pairURL},
			func(s *service) { s.status["pair"] = 503 })},
		{"the portal's DNS", issueFailure(auth.HostPair{}, func(s *service) {
			s.client = &http.Client{Transport: &http.Transport{
				DialContext: func(context.Context, string, string) (net.Conn, error) {
					return nil, &net.DNSError{Err: "no such host", Name: "acme.bitrix24.ru"}
				},
			}}
		})},
		{"the upgrade's 404", connectFailure(func(f *fakeSFU, e *end) {
			f.refuseUpgrades(2)
			stale(e)
		})},
		{"the media server's dial", connectFailure(func(_ *fakeSFU, e *end) {
			dialer := *e.dialer
			dialer.NetDialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, "127.0.0.1:1")
			}
			e.dialer = &dialer
		})},
	}
}

//nolint:paralleltest // takes the process log and stderr
func TestNoLogLineNamesThePortalTheConferenceOrAToken(t *testing.T) {
	t.Setenv(authbx.PairKeyEnv, pairKey)
	text := captured(t)
	wholeSession(t)
	var errs []string
	for _, row := range failures() {
		err := row.run(t)
		if err == nil {
			t.Errorf("%s: no error", row.name)
			continue
		}
		var dns *net.DNSError
		if row.name == "the portal's DNS" && !errors.As(err, &dns) {
			t.Errorf("%s: the chain is lost: %v", row.name, err)
		}
		logger.Infof("%s: %v", row.name, err)
		errs = append(errs, err.Error())
	}
	all := text()
	if !strings.Contains(all, "bitrix24: ") {
		t.Fatal("nothing was captured")
	}
	for _, line := range append(strings.Split(all, "\n"), errs...) {
		for _, name := range named {
			if strings.Contains(line, name) {
				t.Errorf("%q is named in: %s", name, line)
				break
			}
		}
	}
}
