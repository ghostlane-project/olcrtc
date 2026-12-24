// Portions adapted from kulikov0/whitelist-bypass (MIT), its Bitrix24 relay.

package bitrix24

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
	"github.com/openlibrecommunity/olcrtc/internal/names"
)

const (
	// keepGuestHash is measured: the hash of the last register brings a guest
	// back as the same portal user.
	keepGuestHash = true

	hashCookie   = "BITRIX_CALL_HASH"
	maxNameRunes = 64
	csrfRefused  = "invalid_csrf"
	csrfHeader   = "X-Bitrix-Csrf-Token"
	registerPath = "/rest/call.user.register.json"
	ajaxPath     = "/bitrix/services/main/ajax.php"
	joinAction   = "call.Call.tryJoinCall"

	// A guest whose host has not opened the call yet asks again.
	hostRetry = 3 * time.Second
	hostWait  = time.Minute

	// pageStall is the quiet a page read is given up after, pageTries how
	// often it is asked and pageLimit what all of them may take.
	pageStall = 4 * time.Second
	pageTries = 3
	pageLimit = 30 * time.Second

	stepPage     = "conference page"
	stepRegister = "register"
	stepJoin     = "join call"
)

var (
	errStalled = errors.New("no bytes arrived")

	conferenceRE = regexp.MustCompile(`conferenceId:\s*'([^']+)'`)
	chatRE       = regexp.MustCompile(`chatId:\s*'([^']+)'`)
	aliasFieldRE = regexp.MustCompile(`alias:\s*'([^']+)'`)
	sessRE       = regexp.MustCompile(`bitrix_sessid["']?\s*[:=]\s*["']([a-f0-9]{8,})`)
)

// GuestPage is what the guest's conference page says. A field not found is
// empty.
type GuestPage struct{ ConferenceID, ChatID, Alias, SessID string }

// ReadGuestPage picks the four fields out of the page.
func ReadGuestPage(body []byte) GuestPage {
	field := func(re *regexp.Regexp) string {
		if m := re.FindSubmatch(body); m != nil {
			return string(m[1])
		}
		return ""
	}
	return GuestPage{
		ConferenceID: field(conferenceRE), ChatID: field(chatRE),
		Alias: field(aliasFieldRE), SessID: field(sessRE),
	}
}

// guestCall is the running call as the portal hands it to a guest.
type guestCall struct{ uuid, token string }

// guestKey is one tunnel: its room and the name it goes under, which is made
// once per link and the same at every rejoin. A probe of the same room is
// another tunnel, so it cannot take the live one's place in the call.
type guestKey struct{ room, name string }

// guestMemory is what a tunnel keeps between joins: the hash that brings it
// back as the same portal user, and the conference page, which a rejoin does
// not need to load again.
type guestMemory struct {
	hash string
	page *GuestPage
}

func (f *flight) key() guestKey { return guestKey{room: f.room.ID(), name: f.cfg.Name} }

func (p *Provider) recall(key guestKey) guestMemory {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.guests[key]
}

func (p *Provider) remember(key guestKey, change func(*guestMemory)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.guests == nil {
		p.guests = make(map[guestKey]guestMemory)
	}
	m := p.guests[key]
	change(&m)
	p.guests[key] = m
}

// guestRun is what one Issue has in hand while it waits for the host.
type guestRun struct {
	page      GuestPage
	userToken string
	// stale says the page or the user token is older than this try, so a
	// refusal may be theirs.
	stale bool
}

// guest runs the guest's path on one cookie jar. A host that has not opened
// the call yet is waited for here, for the first join and for a rejoin alike.
// Only the steps that can change that answer are repeated.
//
// ai-generated: guest and its wait.
func (f *flight) guest(ctx context.Context) (auth.Credentials, error) {
	client, err := f.withJar()
	if err != nil {
		return auth.Credentials{}, err
	}
	var (
		run     guestRun
		first   time.Time
		renewed bool
	)
	for {
		creds, err := f.guestTry(ctx, client, &run)
		switch {
		case err == nil:
			return creds, nil
		case ctx.Err() != nil:
			return auth.Credentials{}, err
		case errors.Is(err, ErrNoHost):
		case run.stale && !renewed:
			// What was kept may be what was refused: the whole path once more.
			f.p.remember(f.key(), func(m *guestMemory) { m.page = nil })
			run, renewed = guestRun{}, true
			continue
		default:
			return auth.Credentials{}, err
		}
		if first.IsZero() {
			first = f.p.clock()
		}
		if f.p.clock().Sub(first)+hostRetry > hostWait {
			// A minute without a host: the next join reads the page again, in
			// case it was the conference that went.
			f.p.remember(f.key(), func(m *guestMemory) { m.page = nil })
			return auth.Credentials{}, err
		}
		if stopped := f.p.pause(ctx, hostRetry); stopped != nil {
			return auth.Credentials{}, fmt.Errorf("%w: %w", err, stopped)
		}
		run.stale = true
	}
}

// pause waits for d unless ctx ends first.
func (p *Provider) pause(ctx context.Context, d time.Duration) error {
	if p.sleep != nil {
		return p.sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("bitrix24: wait for the host: %w", ctx.Err())
	}
}

// enter gets the user token, on the kept page where there is one.
func (f *flight) enter(ctx context.Context, client *http.Client, run *guestRun) error {
	if kept := f.p.recall(f.key()).page; kept != nil {
		run.page, run.stale = *kept, true
		f.hide(kept.ConferenceID, kept.ChatID, kept.Alias, kept.SessID)
	} else {
		page, err := f.page(ctx, client)
		if err != nil {
			return err
		}
		run.page = page
	}
	token, err := f.register(ctx, client, run.page)
	if err != nil {
		return err
	}
	run.userToken = token
	return nil
}

// guestTry asks for the running call and trades it at the load balancer,
// entering the conference first if it has not yet.
func (f *flight) guestTry(ctx context.Context, client *http.Client, run *guestRun) (auth.Credentials, error) {
	if run.userToken == "" {
		if err := f.enter(ctx, client, run); err != nil {
			return auth.Credentials{}, err
		}
	}
	call, err := f.tryJoinCall(ctx, client, &run.page)
	if err == nil || errors.Is(err, ErrNoHost) {
		page := run.page
		f.p.remember(f.key(), func(m *guestMemory) { m.page = &page })
	}
	if err != nil {
		return auth.Credentials{}, err
	}
	joined, status, err := f.join(ctx, lbRequest(run.userToken, call.token, call.uuid), false)
	switch {
	case err != nil:
		return auth.Credentials{}, err
	case status == http.StatusNotFound:
		return auth.Credentials{}, badStatus(ErrNoHost, stepBalancer, status)
	case status != http.StatusOK:
		return auth.Credentials{}, badStatus(ErrUnreachable, stepBalancer, status)
	case !joined.usable():
		return auth.Credentials{}, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepBalancer, errBadAnswer)
	}
	return f.credentials(RoleGuest, joined), nil
}

// request builds a portal request as the browser on the portal's page would.
func (f *flight) request(ctx context.Context, method, pathQuery, form string) (*http.Request, error) {
	base := f.p.portalBase
	if base == "" {
		base = f.room.Origin()
	}
	req, err := http.NewRequestWithContext(ctx, method, base+pathQuery, strings.NewReader(form))
	if err != nil {
		return nil, fmt.Errorf("%w: build request: %w", ErrUnreachable, err)
	}
	BrowserHeaders(req.Header, f.room.Origin(), form != "")
	return req, nil
}

// page loads the conference page. It is large, and from some networks some of
// the portal's addresses stop sending part of the way (measured 12-24): a
// read that goes quiet is given up and asked again on a new connection, which
// normally reaches another address. A slow page that keeps coming is read to
// its end.
func (f *flight) page(ctx context.Context, client *http.Client) (GuestPage, error) {
	ctx, cancel := context.WithTimeout(ctx, pageLimit)
	defer cancel()
	var (
		got     reply
		stalled bool
		err     error
	)
	for range pageTries {
		got, stalled, err = f.askPage(ctx, client)
		if !stalled || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return GuestPage{}, err
	}
	switch got.status {
	case http.StatusOK:
	case http.StatusNotFound:
		return GuestPage{}, badStatus(ErrConferenceGone, stepPage, got.status)
	default:
		return GuestPage{}, badStatus(ErrUnreachable, stepPage, got.status)
	}
	page := ReadGuestPage(got.body)
	f.hide(page.ConferenceID, page.ChatID, page.Alias, page.SessID)
	if page.ConferenceID == "" || page.ChatID == "" || page.SessID == "" {
		return GuestPage{}, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepPage, errBadAnswer)
	}
	if page.Alias == "" {
		page.Alias = f.room.Alias
	}
	return page, nil
}

// askPage is one try at the page. stalled says it failed for want of bytes.
func (f *flight) askPage(ctx context.Context, client *http.Client) (reply, bool, error) {
	quiet := f.p.stall
	if quiet == 0 {
		quiet = pageStall
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(quiet, func() { cancel(errStalled) })
	defer timer.Stop()
	req, err := f.request(ctx, http.MethodGet, "/video/"+f.room.Alias, "")
	if err != nil {
		return reply{}, false, err
	}
	// The connection is not used again: over HTTP/2 giving a request up would
	// otherwise leave the next one on the same silent connection.
	req.Close = true
	unbounded := *client
	unbounded.Timeout = 0 // the quiet rule and pageLimit bound it
	got, err := sendThrough(&unbounded, req, stepPage, func(body io.Reader) io.Reader {
		timer.Reset(quiet)
		return &kicking{r: body, kick: func() { timer.Reset(quiet) }}
	})
	if err != nil && errors.Is(context.Cause(ctx), errStalled) {
		return reply{}, true, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepPage, errStalled)
	}
	return got, false, err
}

// kicking says so at every read that brought something.
type kicking struct {
	r    io.Reader
	kick func()
}

func (k *kicking) Read(p []byte) (int, error) {
	n, err := k.r.Read(p)
	if n > 0 {
		k.kick()
	}
	return n, err //nolint:wrapcheck // a reader hands io.EOF on as it is
}

// formBody encodes name and value pairs in the order given, as the page does.
func formBody(pairs ...string) string {
	var b strings.Builder
	for i := 0; i+1 < len(pairs); i += 2 {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(url.QueryEscape(pairs[i]) + "=" + url.QueryEscape(pairs[i+1]))
	}
	return b.String()
}

func registerForm(page GuestPage, hash, name string) string {
	return formBody("call_auth_id", "guest", "videoconf_id", page.ConferenceID, "call_chat_id", page.ChatID,
		"alias", page.Alias, "user_hash", hash, "name", name)
}

func (f *flight) register(ctx context.Context, client *http.Client, page GuestPage) (string, error) {
	hash := f.p.recall(f.key()).hash
	f.hide(hash)
	req, err := f.request(ctx, http.MethodPost, registerPath, registerForm(page, hash, guestName(f.cfg.Name)))
	if err != nil {
		return "", err
	}
	got, err := send(client, req, stepRegister)
	if err != nil {
		return "", err
	}
	if got.status != http.StatusOK {
		return "", badStatus(ErrUnreachable, stepRegister, got.status)
	}
	var answer struct {
		Result struct {
			UserToken string `json:"userToken"` //nolint:tagliatelle // the service's own field names
		} `json:"result"`
	}
	if err := json.Unmarshal(got.body, &answer); err != nil {
		return "", fmt.Errorf("%w: %s: decode: %w", ErrUnreachable, stepRegister, err)
	}
	if answer.Result.UserToken == "" {
		return "", fmt.Errorf("%w: %s: %w", ErrUnreachable, stepRegister, errBadAnswer)
	}
	f.hide(answer.Result.UserToken)
	f.keepHash(got.cookies)
	return answer.Result.UserToken, nil
}

func (f *flight) keepHash(cookies []*http.Cookie) {
	if !keepGuestHash {
		return
	}
	for _, c := range cookies {
		if c.Name == hashCookie && c.Value != "" {
			f.hide(c.Value)
			f.p.remember(f.key(), func(m *guestMemory) { m.hash = c.Value })
		}
	}
}

// guestName takes the digits out, since the service refuses a name that holds
// one, and cuts to 64 runes; a generated name stands in for an empty one.
func guestName(name string) string {
	clean := withoutDigits(name)
	if clean == "" {
		clean = withoutDigits(names.Generate())
	}
	if r := []rune(clean); len(r) > maxNameRunes {
		return strings.TrimSpace(string(r[:maxNameRunes]))
	}
	return clean
}

func withoutDigits(s string) string {
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsDigit(r) {
			return -1
		}
		return r
	}, s))
}

func joinQuery(sessid string) string {
	return "action=" + joinAction + "&sessid=" + url.QueryEscape(sessid)
}

func joinForm(chatID, sessid string) string {
	return formBody("entityType", "chat", "entityId", "chat"+chatID, "provider", "Bitrix",
		"callType", "2", "sessid", sessid)
}

// joinAnswer is the answer of tryJoinCall.
type joinAnswer struct {
	Status string `json:"status"`
	Data   struct {
		Success *bool `json:"success"`
		Call    struct {
			UUID string `json:"UUID"` //nolint:tagliatelle // the service's own field names
		} `json:"call"`
		CallToken string `json:"callToken"` //nolint:tagliatelle // the service's own field names
	} `json:"data"`
	Errors []struct {
		Code       any `json:"code"`
		CustomData struct {
			CSRF string `json:"csrf"`
		} `json:"customData"` //nolint:tagliatelle // the service's own field names
	} `json:"errors"`
}

// renewedCSRF is the token a CSRF refusal hands out, or "".
func (a joinAnswer) renewedCSRF() string {
	if len(a.Errors) == 0 || a.Errors[0].Code != csrfRefused {
		return ""
	}
	return a.Errors[0].CustomData.CSRF
}

// tryJoinCall asks for the running call, once more if the portal renews the
// CSRF token, which page then holds.
func (f *flight) tryJoinCall(ctx context.Context, client *http.Client, page *GuestPage) (guestCall, error) {
	sessid := page.SessID
	answer, status, err := f.askCall(ctx, client, page.ChatID, sessid)
	if err != nil {
		return guestCall{}, err
	}
	if renewed := answer.renewedCSRF(); renewed != "" {
		f.hide(renewed)
		page.SessID = renewed
		answer, status, err = f.askCall(ctx, client, page.ChatID, renewed)
		if err != nil {
			return guestCall{}, err
		}
	}
	switch {
	case status != http.StatusOK:
		return guestCall{}, badStatus(ErrUnreachable, stepJoin, status)
	case answer.Status != "success":
		return guestCall{}, fmt.Errorf("%w: %s: refused", ErrUnreachable, stepJoin)
	case answer.Data.Success != nil && !*answer.Data.Success:
		return guestCall{}, fmt.Errorf("%w: %s: no call to join", ErrNoHost, stepJoin)
	case answer.Data.Call.UUID == "" || answer.Data.CallToken == "":
		return guestCall{}, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepJoin, errBadAnswer)
	}
	f.hide(answer.Data.CallToken)
	return guestCall{uuid: answer.Data.Call.UUID, token: answer.Data.CallToken}, nil
}

// askCall sends one tryJoinCall. An answer that is not the expected JSON is an
// error only on a 200: the status says enough otherwise.
func (f *flight) askCall(ctx context.Context, client *http.Client, chatID, sessid string) (joinAnswer, int, error) {
	var answer joinAnswer
	req, err := f.request(ctx, http.MethodPost, ajaxPath+"?"+joinQuery(sessid), joinForm(chatID, sessid))
	if err != nil {
		return answer, 0, err
	}
	req.Header.Set(csrfHeader, sessid)
	got, err := send(client, req, stepJoin)
	if err != nil {
		return answer, 0, err
	}
	if err := json.Unmarshal(got.body, &answer); err != nil && got.status == http.StatusOK {
		return answer, 0, fmt.Errorf("%w: %s: decode: %w", ErrUnreachable, stepJoin, err)
	}
	return answer, got.status, nil
}
