package server

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	cryptopkg "github.com/openlibrecommunity/olcrtc/internal/crypto"
)

// ai-generated: simulate writes in the meter and ring reload tests.
func (m *meter) add(sessionID string, up, down uint64) {
	in, out := m.countersFor(sessionID)
	if in != nil {
		in.Add(up)
		out.Add(down)
	}
}

// ai-generated: a handler with no connected clients.
func noSessions() int { return 0 }

func TestMeterAttributesPerKeyAndTotals(t *testing.T) {
	m := newMeter()
	m.bind("sess-A", "keyaaa0000000000")
	m.bind("sess-B", "keybbb0000000000")

	m.add("sess-A", 100, 200)
	m.add("sess-A", 10, 20)
	m.add("sess-B", 1, 2)
	m.add("unbound-session", 999, 999) // no bound key → ignored

	snap := m.snapshot()
	if snap.Keys["keyaaa0000000000"] != (StatsDirection{Up: 110, Down: 220}) {
		t.Fatalf("key A = %+v", snap.Keys["keyaaa0000000000"])
	}
	if snap.Keys["keybbb0000000000"] != (StatsDirection{Up: 1, Down: 2}) {
		t.Fatalf("key B = %+v", snap.Keys["keybbb0000000000"])
	}
	if snap.Total != (StatsDirection{Up: 111, Down: 222}) {
		t.Fatalf("total = %+v", snap.Total)
	}
	if len(snap.Keys) != 2 {
		t.Fatalf("unbound traffic leaked a bucket: %d keys", len(snap.Keys))
	}
}

func TestMeterBindIgnoresEmptyKey(t *testing.T) {
	m := newMeter()
	m.bind("sess", "") // legacy/unpaired → not metered
	m.add("sess", 500, 500)
	if len(m.snapshot().Keys) != 0 {
		t.Fatal("empty-key session was metered")
	}
}

func TestStatsHandlerServesContractJSON(t *testing.T) {
	m := newMeter()
	m.bind("s", "deadbeefdeadbeef")
	m.add("s", 7, 9)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/stats", http.NoBody)
	m.statsHandler(func() LinkState { return LinkUp }, noReason, "", noSessions).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	var body StatsBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("bad json: %v (%s)", err, rec.Body.String())
	}
	if body.Keys["deadbeefdeadbeef"].Up != 7 || body.Keys["deadbeefdeadbeef"].Down != 9 {
		t.Fatalf("body = %s", rec.Body.String())
	}
	if body.Total.Up != 7 || body.Total.Down != 9 {
		t.Fatalf("total = %+v", body.Total)
	}
}

// TestStatsHandlerReportsTheLinkState pins the field an operator's agent
// reads to tell a server a client could pair with from one that is still
// looking for its room - and pins that adding it moved no other field.
func TestStatsHandlerReportsTheLinkState(t *testing.T) {
	for _, state := range []LinkState{LinkConnecting, LinkUp, LinkDown} {
		t.Run(string(state), func(t *testing.T) {
			m := newMeter()
			m.bind("s", "deadbeefdeadbeef")
			m.add("s", 7, 9)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/stats", http.NoBody)
			m.statsHandler(func() LinkState { return state }, noReason, "", noSessions).ServeHTTP(rec, req)

			var body StatsBody
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("bad json: %v (%s)", err, rec.Body.String())
			}
			if body.Link != state {
				t.Fatalf("link = %q, want %q (%s)", body.Link, state, rec.Body.String())
			}
			if body.Keys["deadbeefdeadbeef"] != (StatsDirection{Up: 7, Down: 9}) {
				t.Fatalf("the per-key totals moved: %s", rec.Body.String())
			}
			if body.Total != (StatsDirection{Up: 7, Down: 9}) {
				t.Fatalf("the grand total moved: %s", rec.Body.String())
			}

			// A parser written before the field decodes keys and total by
			// name, so the object has to keep carrying them - and carry the
			// new one beside them, not inside them.
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
				t.Fatalf("bad json: %v (%s)", err, rec.Body.String())
			}
			// ai-generated: zero is explicit even with no authenticated clients.
			if len(raw) != 4 || raw["keys"] == nil || raw["total"] == nil || string(raw["activeSessions"]) != "0" {
				t.Fatalf("the /stats object is no longer {link, activeSessions, keys, total}: %s", rec.Body.String())
			}
			if got := string(raw["link"]); got != strconv.Quote(string(state)) {
				t.Fatalf("link = %s, want %s", got, strconv.Quote(string(state)))
			}
		})
	}
}

// noReason is a reason source that has none.
func noReason() string { return "" }

// TestStatsHandlerNamesTheServersKey pins the field an operator's agent reads
// to tell clients which server to trust: the public half of the identity this
// very process proves itself with, whatever its link is doing, and no field at
// all for a server without one.
func TestStatsHandlerNamesTheServersKey(t *testing.T) {
	identity := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	for name, tc := range map[string]struct {
		identity ed25519.PrivateKey
		want     string
	}{
		"with an identity": {identity, strconv.Quote(cryptopkg.PublicHex(identity))},
		"without one":      {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			s := &Server{meter: newMeter(), identity: tc.identity}
			rec := httptest.NewRecorder()
			s.statsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats", http.NoBody))
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
				t.Fatalf("bad json: %v (%s)", err, rec.Body.String())
			}
			got, present := raw["server_key"]
			if string(got) != tc.want || present != (tc.want != "") {
				t.Fatalf("server_key = %s, want %s (%s)", got, tc.want, rec.Body.String())
			}
			if raw["keys"] == nil || raw["total"] == nil || raw["link"] == nil {
				t.Fatalf("the other fields moved: %s", rec.Body.String())
			}
		})
	}
}

// TestStatsHandlerReportsTheReasonOnlyWhileTheLinkIsNotUp pins the reason
// field an operator's agent reads beside link: a refused join's bounded code
// while the server is connecting or down, never while it is up, and absent
// when no refusal named one.
//
// ai-generated: the test (vkteams v0.18.0, reason codes).
func TestStatsHandlerReportsTheReasonOnlyWhileTheLinkIsNotUp(t *testing.T) {
	for _, tc := range []struct {
		state  LinkState
		reason string
		want   string
	}{
		{LinkConnecting, "link_unknown", "link_unknown"},
		{LinkDown, "guests_refused", "guests_refused"},
		{LinkUp, "link_unknown", ""},
		{LinkDown, "", ""},
	} {
		m := newMeter()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/stats", http.NoBody)
		m.statsHandler(func() LinkState { return tc.state }, func() string { return tc.reason }, "", noSessions).ServeHTTP(rec, req)
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
			t.Fatalf("bad json: %v (%s)", err, rec.Body.String())
		}
		got, present := raw["reason"]
		switch {
		case tc.want == "" && present:
			t.Errorf("%s/%q: reason present: %s", tc.state, tc.reason, rec.Body.String())
		case tc.want != "" && string(got) != strconv.Quote(tc.want):
			t.Errorf("%s/%q: reason = %s, want %q", tc.state, tc.reason, got, tc.want)
		}
	}
}

// ai-generated: poll the same handler across session changes and a fresh meter.
func TestStatsSessionsAndEpoch(t *testing.T) {
	rig := newReloadRig(t, ringPSKA)
	s := rig.s
	handler := s.statsHandler()
	poll := func(want int) string {
		t.Helper()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats", http.NoBody))
		var body StatsBody
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.ActiveSessions != want {
			t.Fatalf("activeSessions = %d, want %d", body.ActiveSessions, want)
		}
		epoch := rec.Header().Get("Olcrtc-Meter-Epoch")
		id, err := uuid.Parse(epoch)
		if err != nil || id.String() != epoch || id.Version() != 4 {
			t.Fatalf("invalid meter epoch %q", epoch)
		}
		return epoch
	}
	epoch := poll(0)
	_, one := rig.join(t, "one", ringPSKA)
	_, two := rig.join(t, "two", ringPSKA)
	if poll(2) != epoch {
		t.Fatal("opening sessions changed the epoch")
	}
	s.endPeer(one, "closed", false)
	poll(1)
	s.endPeer(two, "closed", false)
	if poll(0) != epoch {
		t.Fatal("closing sessions changed the epoch")
	}
	handler = (&Server{meter: newMeter()}).statsHandler()
	if poll(0) == epoch {
		t.Fatal("new meter reused the previous epoch")
	}
}

// ai-generated: readers must see totals derived from exactly the published key samples.
func TestConcurrentMeterSnapshots(t *testing.T) {
	m := newMeter()
	m.bind("a", "first")
	m.bind("b", "second")
	var wg sync.WaitGroup
	for _, sid := range []string{"a", "b", "a", "b"} {
		up, down := m.countersFor(sid)
		wg.Go(func() {
			for range 10000 {
				up.Add(1)
				down.Add(2)
			}
		})
		wg.Go(func() {
			for range 1000 {
				body := m.snapshot()
				a, b := body.Keys["first"], body.Keys["second"]
				if body.Total != (StatsDirection{Up: a.Up + b.Up, Down: a.Down + b.Down}) {
					t.Errorf("inconsistent snapshot: %+v", body)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := m.snapshot().Total; got != (StatsDirection{Up: 40000, Down: 80000}) {
		t.Fatalf("total = %+v", got)
	}
}

// ai-generated: allow the copy goroutine to finish accounting for the write we just read.
func waitForTraffic(t *testing.T, m *meter, key string, want StatsDirection) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		body := m.snapshot()
		if body.Keys[key] == want && body.Total == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("live traffic = %+v, want %+v", body, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// ai-generated: an access log can still resolve keys with statistics disabled.
func TestMeterDisabled(t *testing.T) {
	logOnly := &meter{sessionKey: make(map[string]string)}
	logOnly.bind("sid", "key")
	if logOnly.keyOf("sid") != "key" {
		t.Fatal("lost access log binding")
	}
	for _, m := range []*meter{nil, logOnly} {
		if up, down := m.countersFor("sid"); up != nil || down != nil {
			t.Fatal("got live counters with stats disabled")
		}
	}
}
