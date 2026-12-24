package bitrix24

// ai-generated: the whole file.

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
)

const fakeOrigin = "https://acme.bitrix24.ru"

// tlsServer serves handler on TLS and returns a dialer that takes every host
// to it.
func tlsServer(t *testing.T, handler http.Handler) *websocket.Dialer {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	addr := srv.Listener.Addr().String()
	transport, ok := srv.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("no transport")
	}
	config := &tls.Config{RootCAs: transport.TLSClientConfig.RootCAs, ServerName: "example.com",
		MinVersion: tls.VersionTLS12}
	return &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
		TLSClientConfig:  config,
		HandshakeTimeout: 5 * time.Second,
	}
}

func testURL(t *testing.T) string {
	t.Helper()
	u, err := signalURL(fakeMediaURL, fakeRoomData)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestTheUpgradeCarriesTheBrowserAndNothingElse(t *testing.T) {
	t.Parallel()
	seen := make(chan *http.Request, 1)
	d := tlsServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Clone(context.Background())
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		if conn, err := up.Upgrade(w, r, nil); err == nil {
			_ = conn.Close()
		}
	}))
	sig, err := dialSignal(context.Background(), d, testURL(t), signalHeader(fakeOrigin))
	if err != nil {
		t.Fatal(err)
	}
	defer sig.close()
	r := <-seen
	if r.UserAgent() != authbx.UserAgent || r.Header.Get("Origin") != fakeOrigin ||
		r.Header.Get("Accept-Language") != authbx.AcceptLanguage || r.Header.Get("Cache-Control") != "no-cache" ||
		r.Header.Get("Pragma") != "no-cache" {
		t.Errorf("headers = %v", r.Header)
	}
	if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
		t.Errorf("headers = %v", r.Header)
	}
	if _, want, _ := strings.Cut(testURL(t), "?"); r.URL.RawQuery != want {
		t.Errorf("query = %q", r.URL.RawQuery)
	}
}

func TestRoomNotFoundAtTheUpgradeIsItsOwnError(t *testing.T) {
	t.Parallel()
	for status, gone := range map[int]bool{http.StatusNotFound: true, http.StatusForbidden: false} {
		d := tlsServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"error":{"code":5,"message":"room not found"}}`)
		}))
		_, err := dialSignal(context.Background(), d, testURL(t), signalHeader(fakeOrigin))
		if err == nil || errors.Is(err, errRoomNotFound) != gone {
			t.Fatalf("%d: %v", status, err)
		}
		if msg := err.Error(); strings.Contains(msg, "cm9vbS1kYXRh") || strings.Contains(msg, "media.example.test") {
			t.Errorf("%d: the error names the call: %s", status, msg)
		}
	}
}

func TestATransportErrorNamesNoHost(t *testing.T) {
	t.Parallel()
	d := &websocket.Dialer{NetDialContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, &net.DNSError{Err: "no such host", Name: "media.example.test"}
	}}
	_, err := dialSignal(context.Background(), d, testURL(t), signalHeader(fakeOrigin))
	var dns *net.DNSError
	if !errors.As(err, &dns) || strings.Contains(err.Error(), "media.example") {
		t.Fatalf("err = %v", err)
	}
}

func TestPingsGoAtTheJoinsInterval(t *testing.T) {
	t.Parallel()
	if got := pingEvery(joinInfo{}); got != 5*time.Second {
		t.Fatalf("pingEvery = %s", got)
	}
	var pings atomic.Int32
	d := tlsServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if strings.HasPrefix(string(frame), `{"pingReq":`) {
				pings.Add(1)
			}
		}
	}))
	sig, err := dialSignal(context.Background(), d, testURL(t), signalHeader(fakeOrigin))
	if err != nil {
		t.Fatal(err)
	}
	defer sig.close()
	go sig.ping(pingEvery(joinInfo{PingInterval: time.Second}))
	time.Sleep(2500 * time.Millisecond)
	if n := pings.Load(); n < 2 {
		t.Fatalf("%d pings in 2.5 s", n)
	}
}
