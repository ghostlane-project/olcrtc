package server

import (
	"context"
	"errors"
	"testing"

	"github.com/openlibrecommunity/olcrtc/internal/auth"
	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// ai-generated: the pair source a server is configured with reaches the
// transport its link is brought up on.
func TestLinkConfigCarriesTheHostPair(t *testing.T) {
	want := auth.HostPair{URL: "https://coord.example.test/api/v1/agent/olcrtc/bitrix24/pair"}
	refused := errors.New("seen enough")
	var got auth.HostPair
	transport.Register("hostpair-probe", func(_ context.Context, cfg transport.Config) (transport.Transport, error) {
		got = cfg.HostPair
		return nil, refused
	})
	s := &Server{}
	err := s.bringUpLink(context.Background(), Config{Transport: "hostpair-probe", HostPair: want}, func() {})
	if !errors.Is(err, refused) || got != want {
		t.Fatalf("bringUpLink() error = %v, HostPair = %+v", err, got)
	}
}
