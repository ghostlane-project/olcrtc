package bitrix24

// ai-generated: the whole file.

import (
	"errors"
	"fmt"
	"testing"
)

func TestMaskTextMasksAddressesAndKeepsVersions(t *testing.T) {
	for in, want := range map[string]string{
		"cand 192.0.2.10:3478 and [2001:db8::10]:3478 via turns:turn.example.test:443": "cand <addr>:3478 and " +
			"[<addr>]:3478 via turns:turn.example.test:443",
		"sdk=js&version=1.6.7&protocol=8":                   "sdk=js&version=1.6.7&protocol=8",
		"wss://media.example.test/rtc?roomData=cm9v&x=1":    "wss://media.example.test/rtc?roomData=<withheld>&x=1",
		`{"roomData" : "cm9v"}`:                             `{"roomData":"<withheld>"}`,
		"token " + fakeCallToken + " end":                   "token <token> end",
		"https://ACME.Bitrix24.RU/x acme-2.bitrix24.com.br": "https://<portal>/x <portal>",
		"from ::1 and fe80::1ff:fe23:4567:890a":             "from <addr> and <addr>",
		"join https://slb.bitrix24.tech/v2/join":            "join https://slb.bitrix24.tech/v2/join",
	} {
		if got := MaskText(in); got != want {
			t.Errorf("MaskText(%q) = %q, want %q", in, got, want)
		}
	}
	got := MaskText("a=x%2Fy+z b=x/y z c=acme.bitrix24.ru d=acme", "x/y z", "acme", "acme.bitrix24.ru", "")
	if want := "a=<withheld> b=<withheld> c=<withheld> d=<withheld>"; got != want {
		t.Errorf("secrets: %q, want %q", got, want)
	}

	if Withhold(nil) != nil {
		t.Error("Withhold(nil) != nil")
	}
	base := errors.New("dial 192.0.2.10:443")
	once := Withhold(fmt.Errorf("at acme.bitrix24.ru: %w", base))
	if twice := Withhold(once); twice.Error() != once.Error() || !errors.Is(twice, base) {
		t.Errorf("withheld twice reads %q, once %q", twice, once)
	}
	if once.Error() != "at <portal>: dial <addr>:443" {
		t.Errorf("once = %q", once)
	}
}

// ai-generated: this test. A dial or lookup error writes "address:port: why".
func TestMaskTextTakesAnAddressBeforeItsPortAndColonWhole(t *testing.T) {
	got := MaskText("lookup host on 192.0.2.10:53: no such host")
	if got != "lookup host on <addr>:53: no such host" {
		t.Fatalf("MaskText = %q", got)
	}
}
