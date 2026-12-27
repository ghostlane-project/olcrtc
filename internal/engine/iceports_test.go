package engine

import (
	"errors"
	"testing"
)

// ai-generated: the whole file (net.ice_udp_ports).

func TestParseICEUDPPorts(t *testing.T) {
	for value, want := range map[string]PortRange{
		"":            {},
		"30000-39999": {Low: 30000, High: 39999},
		"1024-1123":   {Low: 1024, High: 1123},
		"60000-65535": {Low: 60000, High: 65535},
	} {
		if got, err := ParseICEUDPPorts(value); err != nil || got != want {
			t.Errorf("ParseICEUDPPorts(%q) = %+v, %v, want %+v", value, got, err, want)
		}
	}
	for _, bad := range []string{
		"30000", "-", "30000-", "-39999", "39999-30000", "30000-30098", "1023-39999", "30000-65536", "0-65535",
		"30000:39999", "30000 - 39999", "30000-39999-40000", "a-b", "+30000-39999",
	} {
		if got, err := ParseICEUDPPorts(bad); !errors.Is(err, ErrICEUDPPorts) || got != (PortRange{}) {
			t.Errorf("ParseICEUDPPorts(%q) = %+v, %v, want ErrICEUDPPorts", bad, got, err)
		}
	}
}

// A peer connection built with the key opens its host candidates on ports of
// the range, every time; without it a port outside comes up soon.
func TestUDPPortsBoundTheHostCandidates(t *testing.T) {
	ports := PortRange{Low: 41000, High: 41099}
	outside := func(ports PortRange) (int, int) {
		gathered, out := 0, 0
		for range 5 {
			for _, c := range gatherHostCandidates(t, PionSettingsOptions{IPv4Only: true, DisableMulticast: true, UDPPorts: ports}) {
				gathered++
				if c.port < 41000 || c.port > 41099 {
					out++
				}
			}
		}
		return gathered, out
	}
	if gathered, out := outside(ports); gathered == 0 || out != 0 {
		t.Fatalf("%d of %d host candidates outside the range", out, gathered)
	}
	if gathered, out := outside(PortRange{}); gathered == 0 || out == 0 {
		t.Fatalf("without the key all %d host candidates are in the range: the test shows nothing", gathered)
	}
}

func TestPionSessionOptionsCarriesTheUDPPorts(t *testing.T) {
	ports := PortRange{Low: 30000, High: 39999}
	if got := (Config{ICEUDPPorts: ports}).Pion().Options(PionSettingsOptions{}).UDPPorts; got != ports {
		t.Fatalf("UDPPorts = %+v, want %+v", got, ports)
	}
	if got := (Config{}).Pion().Options(PionSettingsOptions{}).UDPPorts; got != (PortRange{}) {
		t.Fatalf("a session without the key passed the range %+v", got)
	}
}
