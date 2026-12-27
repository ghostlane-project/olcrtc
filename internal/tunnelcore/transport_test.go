package tunnelcore

import (
	"net"
	"net/netip"
	"testing"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
	"github.com/openlibrecommunity/olcrtc/internal/engine"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

func TestBuildTransportConfigPreservesRoleFields(t *testing.T) {
	resolver := &net.Resolver{PreferGo: true}
	onData := func([]byte) {}
	onPeerData := func(string, []byte) {}
	cfg := BuildTransportConfig(LinkConfig{
		Provider: "provider", RoomURL: "room", Engine: "engine", URL: "url",
		Token: "token", ProviderToken: "auth-token", ChannelID: "channel",
		DNSServer: "dns", Traffic: transport.TrafficConfig{MaxPayloadSize: 4096},
	}, LinkRoleConfig{
		DeviceID: "device", OnData: onData, OnPeerData: onPeerData,
		Resolver: resolver, ProxyAddr: "proxy", ProxyPort: 1080,
		RequireTargetedPeer: true, DefaultICE: "tcp",
	})
	if cfg.DeviceID != "device" || cfg.Resolver != resolver || !cfg.RequireTargetedPeer || cfg.DefaultICE != "tcp" {
		t.Fatalf("role config = %+v", cfg)
	}
	if cfg.OnData == nil || cfg.OnPeerData == nil || cfg.ProxyAddr != "proxy" || cfg.ProxyPort != 1080 {
		t.Fatalf("role callbacks/proxy = %+v", cfg)
	}
	if cfg.Provider != "provider" || cfg.RoomURL != "room" || cfg.Traffic.MaxPayloadSize != 4096 {
		t.Fatalf("shared config = %+v", cfg)
	}
}

// ai-generated: net.ice_local_ip crosses the shared link config.
func TestBuildTransportConfigCarriesTheICELocalIP(t *testing.T) {
	local := netip.MustParseAddr("192.0.2.10")
	if got := BuildTransportConfig(LinkConfig{ICELocalIP: local}, LinkRoleConfig{}).ICELocalIP; got != local {
		t.Fatalf("ICELocalIP = %v, want %v", got, local)
	}
}

// ai-generated: net.ice_udp_ports crosses the shared link config.
func TestBuildTransportConfigCarriesTheICEUDPPorts(t *testing.T) {
	ports := engine.PortRange{Low: 30000, High: 39999}
	if got := BuildTransportConfig(LinkConfig{ICEUDPPorts: ports}, LinkRoleConfig{}).ICEUDPPorts; got != ports {
		t.Fatalf("ICEUDPPorts = %+v, want %+v", got, ports)
	}
}

// ai-generated: the pair source survives the role's config.
func TestBuildTransportConfigCarriesTheHostPair(t *testing.T) {
	want := auth.HostPair{URL: "https://coord.example.test/api/v1/agent/olcrtc/bitrix24/pair"}
	if got := BuildTransportConfig(LinkConfig{HostPair: want}, LinkRoleConfig{}).HostPair; got != want {
		t.Fatalf("HostPair = %+v, want %+v", got, want)
	}
}
