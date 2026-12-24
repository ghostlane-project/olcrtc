package bitrix24

// ai-generated: the whole file.

import (
	"bytes"
	"encoding/json"
	"flag"
	"net/http"
	"os"
	"testing"
)

// The vectors are the path's contract for a second implementation: the Go
// tables below are written to testdata and checked in. Every value is made up.

var writeVectors = flag.Bool("olcrtc.write-bitrix24-vectors", false,
	"write testdata/bitrix24_auth.json from the tables instead of checking it")

const vectorFile = "testdata/bitrix24_auth.json"

type roomRow struct {
	In     string `json:"in"`
	Portal string `json:"portal"` // empty = refused
	Alias  string `json:"alias"`
}

func accepted(in string) roomRow { return roomRow{In: in, Portal: fakePortal, Alias: fakeAlias} }

var roomRows = []roomRow{
	accepted("acme.bitrix24.ru/abcd1234"),
	accepted("https://acme.bitrix24.ru/video/abcd1234"),
	accepted("HTTPS://ACME.Bitrix24.RU/video/abcd1234"),
	accepted("https://acme.bitrix24.ru/video/abcd1234/"),
	accepted("https://acme.bitrix24.ru/video/abcd1234?utm_source=x#top"),
	accepted("  acme.bitrix24.ru/abcd1234  "),
	{In: "acme-2.bitrix24.ru/ABcd1234", Portal: "acme-2.bitrix24.ru", Alias: "ABcd1234"},
	{In: ""},
	{In: "http://acme.bitrix24.ru/abcd1234"},
	{In: "bitrix24.ru/abcd1234"},
	{In: "a.b.bitrix24.ru/abcd1234"},
	{In: "acme.bitrix24.ru.example.org/abcd1234"},
	{In: "acmebitrix24.ru/abcd1234"},
	{In: "acme.bitrix24.xx/abcd1234"},
	{In: "acme.bitrix24.ru:8443/abcd1234"},
	{In: "user@acme.bitrix24.ru/abcd1234"},
	{In: "acme.bitrix24.ru/"},
	{In: "acme.bitrix24.ru/ab-cd1234"},
	{In: "acme.bitrix24.ru/abc"},
	{In: "acme.bitrix24.ru/video/abcd1234/x"},
}

func fakePage() GuestPage {
	return GuestPage{ConferenceID: fakeConference, ChatID: fakeChat, Alias: fakeAlias, SessID: fakeSess}
}

func guestBody(instance, callUUID string) string {
	raw, err := json.Marshal(lbRequest(fakeGuestToken, fakeCallToken, callUUID))
	if err != nil {
		panic(err)
	}
	return string(bytes.Replace(raw, []byte(instanceID), []byte(instance), 1))
}

type failureRow struct {
	Name     string `json:"name"`
	Step     string `json:"step"`
	Status   int    `json:"status"`
	Body     string `json:"body"`
	Location string `json:"location,omitempty"`
	Class    string `json:"class"`
}

func (r failureRow) answer() fakeAnswer {
	a := fakeAnswer{status: r.Status, body: r.Body}
	if r.Location != "" {
		a.header = map[string]string{"Location": r.Location}
	}
	return a
}

var guestFailures = []failureRow{
	{Name: "page 404", Step: stepGet, Status: http.StatusNotFound, Class: "conference gone"},
	{
		Name: "page 302", Step: stepGet, Status: http.StatusFound,
		Location: "https://acme-2.bitrix24.ru/elsewhere", Class: "unreachable",
	},
	{Name: "page 500", Step: stepGet, Status: http.StatusInternalServerError, Class: "unreachable"},
	{
		Name: "page without chatId", Step: stepGet, Status: http.StatusOK, Class: "unreachable",
		Body: `conferenceId: '86420975', "bitrix_sessid":"0123456789abcdef0123456789abcdef"`,
	},
	{Name: "register 403", Step: stepReg, Status: http.StatusForbidden, Class: "unreachable"},
	{Name: "register without userToken", Step: stepReg, Status: 200, Body: `{"result":{}}`, Class: "unreachable"},
	{
		Name: "join status error", Step: stepCall, Status: 200, Class: "unreachable",
		Body: `{"status":"error","data":null,"errors":[{"code":"access_denied"}]}`,
	},
	{
		Name: "join success false", Step: stepCall, Status: 200, Class: "no host",
		Body: `{"status":"success","data":{"success":false},"errors":[]}`,
	},
	{Name: "balancer 500", Step: stepLB, Status: http.StatusInternalServerError, Class: "unreachable"},
	{
		Name: "balancer 404", Step: stepLB, Status: http.StatusNotFound, Class: "no host",
		Body: `{"error":{"code":5,"message":"room not found"}}`,
	},
	{
		Name: "media url not wss", Step: stepLB, Status: 200, Class: "unreachable",
		Body: `{"result":{"roomData":"cm9vbS1kYXRhLWV4YW1wbGU","mediaServerUrl":"https://media.example.test/rtc"}}`,
	},
}

// pageRead is GuestPage with the vector file's field names.
type pageRead struct {
	ConferenceID string `json:"conference_id"`
	ChatID       string `json:"chat_id"`
	Alias        string `json:"alias"`
	SessID       string `json:"sessid"`
}

type askRow struct {
	Name       string `json:"name"`
	Status     int    `json:"status"`
	Body       string `json:"body"`
	RetryAfter string `json:"retry_after,omitempty"`
	Class      string `json:"class"` // empty = the pair is taken
}

func (r askRow) answer() fakeAnswer {
	a := fakeAnswer{status: r.Status, body: r.Body}
	if r.RetryAfter != "" {
		a.header = map[string]string{"Retry-After": r.RetryAfter}
	}
	return a
}

var askRows = []askRow{
	{Name: "a pair", Status: 200, Body: pairBody(fakeUserToken, 43200)},
	{Name: "401", Status: http.StatusUnauthorized, Class: "pair refused"},
	{Name: "403", Status: http.StatusForbidden, Class: "pair refused"},
	{Name: "404", Status: http.StatusNotFound, Class: "pair refused"},
	{Name: "409", Status: http.StatusConflict, Class: "pair refused"},
	{Name: "another 4xx", Status: http.StatusBadRequest, Class: "pair refused"},
	{Name: "429", Status: http.StatusTooManyRequests, RetryAfter: "30", Class: "unreachable"},
	{Name: "503", Status: http.StatusServiceUnavailable, RetryAfter: "30", Class: "unreachable"},
	{Name: "500", Status: http.StatusInternalServerError, Class: "unreachable"},
	{Name: "302", Status: http.StatusFound, Class: "unreachable"},
	{Name: "200 without a pair", Status: 200, Body: `{}`, Class: "unreachable"},
	{Name: "200 with a long reuse", Status: 200, Body: pairBody(fakeUserToken, 86401), Class: "unreachable"},
	{
		Name: "200 with a token of another shape", Status: 200, Class: "unreachable",
		Body: pairBody("not-a-token", 0),
	},
}

type vectors struct {
	Rooms    []roomRow `json:"rooms"`
	Page     string    `json:"page"`
	PageRead pageRead  `json:"page_read"`
	Register string    `json:"register_form"`
	Join     struct {
		Query  string `json:"query"`
		Form   string `json:"form"`
		Header string `json:"csrf_header"`
	} `json:"try_join_call"`
	GuestBalancer string       `json:"guest_balancer_body"`
	Failures      []failureRow `json:"failures"`
	Ask           struct {
		Body    string   `json:"body"`
		Headers []string `json:"header_names"`
		Answers []askRow `json:"answers"`
	} `json:"ask"`
	HostBalancer string      `json:"host_balancer_body"`
	Headers      http.Header `json:"browser_headers"`
	FormHeaders  http.Header `json:"browser_headers_form"`
}

func buildVectors() vectors {
	v := vectors{
		Rooms: roomRows, Page: fakePageBody, PageRead: pageRead(ReadGuestPage([]byte(fakePageBody))),
		Register:      registerForm(fakePage(), "", "Guest"),
		GuestBalancer: guestBody("11111111-2222-4333-8444-555555555555", fakeCallUUID),
		Failures:      guestFailures, Headers: http.Header{}, FormHeaders: http.Header{},
	}
	v.Ask.Body, v.Ask.Answers = askBody(fakeRoomID), askRows
	v.Ask.Headers = []string{"Content-Type", "Accept", PairKeyHeader}
	raw, err := json.Marshal(lbRequest(fakeUserToken, fakeCallToken, fakeHostUUID))
	if err != nil {
		panic(err)
	}
	v.HostBalancer = string(bytes.Replace(raw, []byte(instanceID), []byte("11111111-2222-4333-8444-555555555555"), 1))
	v.Join.Query, v.Join.Form, v.Join.Header = joinQuery(fakeSess), joinForm(fakeChat, fakeSess), csrfHeader
	BrowserHeaders(v.Headers, "https://"+fakePortal, false)
	BrowserHeaders(v.FormHeaders, "https://"+fakePortal, true)
	return v
}

func TestAuthVectors(t *testing.T) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(buildVectors()); err != nil {
		t.Fatal(err)
	}
	if *writeVectors {
		if err := os.WriteFile(vectorFile, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	have, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(have, buf.Bytes()) {
		t.Fatalf("%s is not what the tables write: rerun with -olcrtc.write-bitrix24-vectors", vectorFile)
	}
}
