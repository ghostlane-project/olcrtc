package gate

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	authBitrix24 "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
)

// ai-generated: the whole file (the gate's minter: a host pair asked of the
// portal with the gate's own session, for the server under test).

const (
	// envBitrix24Session is the session the pairs are minted with.
	envBitrix24Session = "OLCRTC_GATE_BITRIX24_SESSION"
	// envBitrix24Guests is the guests the clients come back as.
	envBitrix24Guests = "OLCRTC_GATE_BITRIX24_GUESTS"
	// ownGuests is how many of them the gate's own process has, a guest for
	// each client it starts in turn. The rest are the child clients', a guest
	// for each name.
	ownGuests = 4
	// minSessionValue is the shortest cookie value withheld on its own: a
	// shorter one is a flag or a language code and would blot ordinary text.
	minSessionValue = 8

	mintTimeout   = 15 * time.Second
	mintBodyLimit = 4 << 20
	mintPath      = "/bitrix/services/main/ajax.php"
	mintAction    = "call.Call.getCallToken"
	mintCSRF      = "invalid_csrf"
)

var (
	// ErrGateBitrix24Session is a portal that does not take the gate's
	// session: it ran out, or none was given.
	ErrGateBitrix24Session = errors.New("gate: the portal refused the gate's session (refresh GATE_BITRIX24_SESSION)")

	errMint = errors.New("gate: bitrix24 mint failed")
)

// minter asks one portal for one pair.
type minter struct {
	client  http.Client
	room    authBitrix24.Room
	session string
	stall   time.Duration // 0 is the usual quiet a page read is given up after
}

// mintPair asks the portal for a host's pair of the room with the signed-in
// session, a Cookie header's value. The pair carries no reuse time. A new
// pair voids the one minted before it for the same conference. No error
// names the portal, the conference or the session.
func mintPair(
	ctx context.Context, c *http.Client, room authBitrix24.Room, session string,
) (authBitrix24.Pair, error) {
	if session == "" {
		return authBitrix24.Pair{}, ErrGateBitrix24Session
	}
	m := minter{client: *c, room: room, session: session}
	m.client.Jar = nil
	m.client.Timeout = mintTimeout
	m.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	pair, err := m.pair(ctx)
	if err != nil {
		label, _, _ := strings.Cut(room.Portal, ".")
		secrets := append(sessionSecrets(session), room.Portal, label, room.Alias)
		return authBitrix24.Pair{}, fmt.Errorf("mint: %w", authBitrix24.Withhold(err, secrets...))
	}
	return pair, nil
}

// pair runs the guest page for the chat, the same page signed in for the
// session id, and the token call.
func (m *minter) pair(ctx context.Context) (authBitrix24.Pair, error) {
	var none authBitrix24.Pair
	page, status, err := m.page(ctx)
	if err != nil {
		return none, err
	}
	if status != http.StatusOK || page.ChatID == "" {
		return none, fmt.Errorf("%w: conference page: status %d, no chat id", errMint, status)
	}
	signed, status, err := m.signedPage(ctx)
	switch {
	case err != nil:
		return none, err
	case turnedAway(status):
		return none, fmt.Errorf("%w: signed-in page: status %d", ErrGateBitrix24Session, status)
	case status != http.StatusOK:
		return none, fmt.Errorf("%w: signed-in page: status %d", errMint, status)
	case signed.SessID == "":
		return none, fmt.Errorf("%w: signed-in page: no sessid", ErrGateBitrix24Session)
	}
	return m.token(ctx, page.ChatID, signed.SessID)
}

// signedPage loads the page with the session's cookies, and from here on every
// request brings them and what the portal set on top of them. The PHP part of
// a session runs out within a day and the stored login beside it lasts a year:
// the portal then signs its user in at each request, into a session of that
// request's own, so a token call that did not bring the one the signed-in page
// started would be invalid_csrf for good.
func (m *minter) signedPage(ctx context.Context) (authBitrix24.GuestPage, int, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return authBitrix24.GuestPage{}, 0, fmt.Errorf("%w: cookie jar: %w", errMint, err)
	}
	var cookies []*http.Cookie
	for part := range strings.SplitSeq(m.session, ";") {
		if name, value, ok := strings.Cut(strings.TrimSpace(part), "="); ok {
			cookies = append(cookies, &http.Cookie{
				Name: name, Value: value, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
			})
		}
	}
	jar.SetCookies(&url.URL{Scheme: "https", Host: m.room.Portal, Path: "/"}, cookies)
	m.client.Jar = jar
	return m.page(ctx)
}

// turnedAway says whether a status turns the session away: a redirect to the
// sign-in page or a 4xx that does not only ask to wait.
func turnedAway(status int) bool {
	later := status == http.StatusRequestTimeout || status == http.StatusTooManyRequests
	return status >= 300 && status < 500 && !later
}

// page loads the conference page, with the engine's own rule for a portal
// address that stops part of the way.
func (m *minter) page(ctx context.Context) (authBitrix24.GuestPage, int, error) {
	status, body, err := authBitrix24.LoadPage(ctx, &m.client, m.stall,
		func(ctx context.Context) (*http.Request, error) {
			return m.request(ctx, http.MethodGet, "/video/"+m.room.Alias, "", "")
		})
	if err != nil {
		return authBitrix24.GuestPage{}, 0, fmt.Errorf("%w: %w", errMint, err)
	}
	return authBitrix24.ReadGuestPage(body), status, nil
}

// request builds one request as the browser on the portal's page would.
func (m *minter) request(ctx context.Context, method, pathQuery, form, csrf string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, m.room.Origin()+pathQuery, strings.NewReader(form))
	if err != nil {
		return nil, fmt.Errorf("%w: build request: %w", errMint, err)
	}
	authBitrix24.BrowserHeaders(req.Header, m.room.Origin(), form != "")
	if csrf != "" {
		req.Header.Set("X-Bitrix-Csrf-Token", csrf)
	}
	return req, nil
}

// post sends one form with the session. The URL, which holds the session id,
// is taken out of a transport error.
func (m *minter) post(ctx context.Context, pathQuery, form, csrf string) (int, []byte, error) {
	req, err := m.request(ctx, http.MethodPost, pathQuery, form, csrf)
	if err != nil {
		return 0, nil, err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, fmt.Errorf("%w: %w", errMint, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, mintBodyLimit))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: read answer: %w", errMint, err)
	}
	return resp.StatusCode, body, nil
}

// mintAnswer is the answer of getCallToken.
type mintAnswer struct {
	Status string `json:"status"`
	Data   struct {
		CallToken string `json:"callToken"` //nolint:tagliatelle // the service's own field names
		UserToken string `json:"userToken"` //nolint:tagliatelle // the service's own field names
	} `json:"data"`
	Errors []struct {
		Code       any `json:"code"`
		CustomData struct {
			CSRF string `json:"csrf"`
		} `json:"customData"` //nolint:tagliatelle // the service's own field names
	} `json:"errors"`
}

// token asks for the pair, once more if the portal renews the CSRF token.
func (m *minter) token(ctx context.Context, chatID, sessid string) (authBitrix24.Pair, error) {
	var (
		answer mintAnswer
		status int
		body   []byte
		err    error
	)
	for range 2 {
		query := "action=" + mintAction + "&sessid=" + url.QueryEscape(sessid)
		form := url.Values{"chatId": {chatID}, "sessid": {sessid}}.Encode()
		status, body, err = m.post(ctx, mintPath+"?"+query, form, sessid)
		if err != nil {
			return authBitrix24.Pair{}, err
		}
		answer = mintAnswer{}
		// The decoder's error can quote the body, which holds the tokens: an
		// answer that does not decode is judged by what did.
		_ = json.Unmarshal(body, &answer)
		if len(answer.Errors) == 0 || answer.Errors[0].Code != mintCSRF || answer.Errors[0].CustomData.CSRF == "" {
			break
		}
		sessid = answer.Errors[0].CustomData.CSRF
	}
	pair := authBitrix24.Pair{CallToken: answer.Data.CallToken, UserToken: answer.Data.UserToken}
	switch {
	case turnedAway(status) || (status == http.StatusOK && answer.Status == "error"):
		return authBitrix24.Pair{}, fmt.Errorf("%w: getCallToken: status %d", ErrGateBitrix24Session, status)
	case status != http.StatusOK || pair.CallToken == "" || pair.UserToken == "":
		return authBitrix24.Pair{}, fmt.Errorf("%w: getCallToken: status %d, no pair", errMint, status)
	}
	return pair, nil
}

// writePairFile leaves the pair at path, readable by the owner alone, as the
// server's pair source wants it.
func writePairFile(path string, pair authBitrix24.Pair) error {
	raw, err := json.Marshal(pair)
	if err != nil {
		return fmt.Errorf("write pair file: %w", err)
	}
	// A file already there keeps its own mode, so it goes first.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("write pair file: %w", err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("write pair file: %w", err)
	}
	return nil
}

// mintClient is the client the pairs are asked with.
func mintClient() *http.Client { return &http.Client{Timeout: mintTimeout} }

// sessionSecrets is what of a session must never leave a run: the whole
// Cookie value and each cookie's own value.
func sessionSecrets(session string) []string {
	if session == "" {
		return nil
	}
	out := []string{session}
	for cookie := range strings.SplitSeq(session, ";") {
		_, value, ok := strings.Cut(cookie, "=")
		if value = strings.TrimSpace(value); ok && len(value) >= minSessionValue && !slices.Contains(out, value) {
			out = append(out, value)
		}
	}
	return out
}

// guestEnv is the setting that brings the client called name back as its guest
// of the pool in this room, none for a pool that has no guest left for it. A
// conference counts every guest that ever joined and then takes no new one, so
// a run that registered its clients anew would use the room up. The name "" is
// the gate's own process.
func (t *LocalTarget) guestEnv(ep Endpoint, name string) ([]string, error) {
	if ep.Provider != providerBitrix24 || len(t.opts.Bitrix24Guests) == 0 {
		return nil, nil
	}
	pool := t.opts.Bitrix24Guests[:min(ownGuests, len(t.opts.Bitrix24Guests))]
	if name != "" {
		t.guestMu.Lock()
		if !slices.Contains(t.guestNames, name) {
			t.guestNames = append(t.guestNames, name)
		}
		at := ownGuests + slices.Index(t.guestNames, name)
		t.guestMu.Unlock()
		if at >= len(t.opts.Bitrix24Guests) {
			return nil, nil
		}
		pool = t.opts.Bitrix24Guests[at : at+1]
	}
	room, err := authBitrix24.ParseRoom(ep.Room)
	if err != nil {
		return nil, fmt.Errorf("bitrix24: %w", err)
	}
	path := filepath.Join(t.opts.WorkDir, "guests-"+cmp.Or(name, "own")+".json")
	if err := authBitrix24.SeedGuests(path, room, pool); err != nil {
		return nil, fmt.Errorf("bitrix24 guests: %w", err)
	}
	return []string{authBitrix24.GuestFileEnv + "=" + path}, nil
}

// ownGuestFile gives the guests of the gate's own process to the clients it
// starts itself. No child inherits the setting, see childEnv.
func (t *LocalTarget) ownGuestFile(ep Endpoint) error {
	env, err := t.guestEnv(ep, "")
	if err != nil || len(env) == 0 {
		return err
	}
	_, path, _ := strings.Cut(env[0], "=")
	if err := os.Setenv(authBitrix24.GuestFileEnv, path); err != nil {
		return fmt.Errorf("bitrix24 guests: %w", err)
	}
	return nil
}

// mintInto mints a pair for the room link into path, and keeps its tokens
// among the run's secrets.
func (t *LocalTarget) mintInto(ctx context.Context, link, path string) error {
	room, err := authBitrix24.ParseRoom(link)
	if err != nil {
		return fmt.Errorf("bitrix24: %w", err)
	}
	pair, err := mintPair(ctx, t.portalClient, room, t.opts.Bitrix24Session)
	if err != nil {
		return fmt.Errorf("bitrix24: %w", err)
	}
	t.mintedMu.Lock()
	t.minted = append(t.minted, pair.CallToken, pair.UserToken)
	t.mintedMu.Unlock()
	return writePairFile(path, pair)
}

// mintedTokens is every token the run's pairs held so far.
func (t *LocalTarget) mintedTokens() []string {
	t.mintedMu.Lock()
	defer t.mintedMu.Unlock()
	return slices.Clone(t.minted)
}
