package server

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	cryptopkg "github.com/openlibrecommunity/olcrtc/internal/crypto"
)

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
	m.statsHandler(func() LinkState { return LinkUp }, noReason, "").ServeHTTP(rec, req)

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
			m.statsHandler(func() LinkState { return state }, noReason, "").ServeHTTP(rec, req)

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
			if len(raw) != 3 || raw["keys"] == nil || raw["total"] == nil {
				t.Fatalf("the /stats object is no longer {link, keys, total}: %s", rec.Body.String())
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
		m.statsHandler(func() LinkState { return tc.state }, func() string { return tc.reason }, "").ServeHTTP(rec, req)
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
