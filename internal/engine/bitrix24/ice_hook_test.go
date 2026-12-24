//go:build olcrtc_testhooks

package bitrix24

// ai-generated: the whole file.

import (
	"slices"
	"testing"

	"github.com/pion/webrtc/v4"
)

func TestTheRelayHookKeepsOnlyTurnsOn443(t *testing.T) {
	t.Setenv("OLCRTC_TEST_ICE_RELAY", "turns443")
	config := iceConfig(wantJoin().ICEServers)
	if len(config.ICEServers) != 1 ||
		!slices.Equal(config.ICEServers[0].URLs, []string{"turns:turn.example.test:443?transport=tcp"}) ||
		config.ICETransportPolicy != webrtc.ICETransportPolicyRelay {
		t.Fatalf("config = %+v", config)
	}
}
