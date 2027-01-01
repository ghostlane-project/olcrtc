// Per-key traffic metering.
//
// The server pairs each peer to one ring key (see muxconn pinning). This
// meter attributes per-stream byte counts to the paired key's stable id and
// exposes the totals on a loopback /stats endpoint an operator's agent polls.
// Only key ids (hex(sha256(key))[:16]) are ever exposed - never the key
// material.
//
// ai-generated: per-key meter behind the crypto.keys ring.
package server

import (
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/openlibrecommunity/olcrtc/internal/muxconn"
)

// keyCounters holds one key's cumulative byte totals since srv start.
// up = client→internet, down = internet→client.
// ai-generated: independent counters updated by concurrent writers.
type keyCounters struct {
	up   atomic.Uint64
	down atomic.Uint64
}

// meter accumulates per-key traffic and maps sessions to their paired key.
// The lock protects bindings and bucket creation. Buckets outlive their flows.
type meter struct {
	// ai-generated: a fresh epoch for each set of counters.
	epoch      string
	mu         sync.Mutex
	perKey     map[string]*keyCounters
	sessionKey map[string]string // sessionID -> keyID
}

func newMeter() *meter {
	return &meter{
		epoch:      uuid.NewString(),
		perKey:     make(map[string]*keyCounters),
		sessionKey: make(map[string]string),
	}
}

// bind records which key a session was paired to. keyID "" (single key
// without an id, or unpaired) is ignored - such traffic stays uncounted
// rather than polluting a bucket. A nil meter (a Server built by hand in
// tests) meters nothing.
func (m *meter) bind(sessionID, keyID string) {
	if m == nil || keyID == "" || sessionID == "" {
		return
	}
	m.mu.Lock()
	m.sessionKey[sessionID] = keyID
	if m.perKey[keyID] == nil {
		m.perKey[keyID] = &keyCounters{}
	}
	m.mu.Unlock()
}

// keyOf is the id of the key a session was bound to, or "" for a session that
// was not: the access log (access.go) names its streams by it.
//
// ai-generated: the whole method (access_log).
func (m *meter) keyOf(sessionID string) string {
	if m == nil {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessionKey[sessionID]
}

// countersFor resolves a flow once, so a later bind cannot move its bytes.
// Both are nil for a session that was bound to no key.
// ai-generated: return optional live totals without locking on each write.
func (m *meter) countersFor(sessionID string) (*atomic.Uint64, *atomic.Uint64) {
	if m == nil {
		return nil, nil
	}
	m.mu.Lock()
	c := m.perKey[m.sessionKey[sessionID]]
	m.mu.Unlock()
	if c == nil {
		return nil, nil
	}
	return &c.up, &c.down
}

// StatsDirection is one {up,down} pair in the /stats JSON. Exported so the
// agent (and integration tests) can decode the endpoint without redefining it.
type StatsDirection struct {
	Up   uint64 `json:"up"`
	Down uint64 `json:"down"`
}

// StatsBody is the /stats response: what the carrier session is doing, then
// per-key totals plus a grand total.
type StatsBody struct {
	// Link says whether the server is joined to its room (see LinkState).
	// It was added beside the totals rather than inside them so a parser
	// that only knows the totals keeps working.
	Link LinkState `json:"link"`
	// Epoch names this run of the counters: a UUID drawn when the server
	// starts. Another value between two samples means that the counts began
	// anew, which the counts cannot say where they have already passed the
	// last sample.
	//
	// ai-generated: the field.
	Epoch string `json:"epoch"`
	// ai-generated: authenticated sessions, including idle ones.
	ActiveSessions int `json:"active_sessions"`
	// Reason is why the service refused the last join, as a bounded code
	// (auth.Reasoned: link_unknown, guests_refused, vk_error for vkteams),
	// while the link is not up; absent when the link is up or no refusal
	// named one (a network failure names none).
	//
	// ai-generated: the field (vkteams v0.18.0, reason codes).
	Reason string `json:"reason,omitempty"`
	// ServerKey is the public half of the identity this process proves itself
	// with (crypto.PublicHex), for the operator's agent to hand to clients;
	// absent for a server without one.
	ServerKey string                    `json:"server_key,omitempty"`
	Keys      map[string]StatsDirection `json:"keys"`
	Total     StatsDirection            `json:"total"`
	// PairDropped counts records dropped unopened because the group that
	// receives them had spent its trial opens; absent while zero.
	PairDropped uint64 `json:"pair_dropped,omitempty"`
}

// snapshot copies the current counters for serialization.
func (m *meter) snapshot() StatsBody {
	m.mu.Lock()
	defer m.mu.Unlock()
	resp := StatsBody{Keys: make(map[string]StatsDirection, len(m.perKey))}
	for keyID, c := range m.perKey {
		// ai-generated: use the same sample for the key and its contribution to total.
		counts := StatsDirection{Up: c.up.Load(), Down: c.down.Load()}
		resp.Keys[keyID] = counts
		resp.Total.Up += counts.Up
		resp.Total.Down += counts.Down
	}
	return resp
}

// statsHandler serves GET /stats with the current snapshot as JSON. link and
// reason are read per request - the carrier state at the moment the agent
// asked, not at the moment the listener was bound - and must not be nil.
// The reason is reported only while the link is not up. serverKey is the
// process's own for as long as it runs, empty for a server without an identity.
//
// ai-generated: the link and reason parameters and the StatsBody fields they
// fill.
func (m *meter) statsHandler(
	link func() LinkState,
	reason func() string,
	serverKey string,
	activeSessions func() int,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		body := m.snapshot()
		// ai-generated: the meter's lifetime and the current session count.
		body.Epoch = m.epoch
		body.ActiveSessions = activeSessions()
		body.Link = link()
		body.ServerKey = serverKey
		body.PairDropped = muxconn.PairDropped()
		if body.Link != LinkUp {
			body.Reason = reason()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	})
	return mux
}
