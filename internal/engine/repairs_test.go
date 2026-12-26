package engine

import (
	"math"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// ai-generated: the whole file. What a lost packet's repair takes from this
// side: asking for it soon and more than once, and still taking it when it
// comes. Both are numbers handed to pion, and a room that lost packets with
// pion's own carried a sixth of what it does.

// TestALostPacketIsAskedForFiveTimesAndSoon leaves holes in a stream behind the
// interceptors an engine registers and counts the requests for each.
func TestALostPacketIsAskedForFiveTimesAndSoon(t *testing.T) {
	t.Parallel()
	registry := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptorsWithOptions(
		&webrtc.MediaEngine{}, registry, DefaultInterceptorOptions()...,
	); err != nil {
		t.Fatalf("RegisterDefaultInterceptorsWithOptions: %v", err)
	}
	chain, err := registry.Build("")
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = chain.Close() }()
	asked := make(chan uint16, 64)
	chain.BindRTCPWriter(interceptor.RTCPWriterFunc(func(pkts []rtcp.Packet, _ interceptor.Attributes) (int, error) {
		for _, pkt := range pkts {
			ask, ok := pkt.(*rtcp.TransportLayerNack)
			if !ok {
				continue
			}
			for _, pair := range ask.Nacks {
				for _, seq := range pair.PacketList() {
					select {
					case asked <- seq:
					default:
					}
				}
			}
		}
		return 0, nil
	}))
	var next []byte
	stream := chain.BindRemoteStream(&interceptor.StreamInfo{
		SSRC: 1, ClockRate: 90_000, RTCPFeedback: []interceptor.RTCPFeedback{{Type: "nack"}},
	}, interceptor.RTPReaderFunc(func(b []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		return copy(b, next), a, nil
	}))
	arrives := func(seq uint16) {
		t.Helper()
		pkt := rtp.Packet{Header: rtp.Header{Version: 2, SSRC: 1, SequenceNumber: seq}, Payload: []byte{0}}
		if next, err = pkt.Marshal(); err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if _, _, err = stream.Read(make([]byte, 64), interceptor.Attributes{}); err != nil {
			t.Fatalf("Read: %v", err)
		}
	}

	const tries = 5
	fastest := time.Duration(math.MaxInt64)
	arrives(0)
	for hole := uint16(1); hole < 12; hole += 2 {
		arrives(hole + 1)
		var first time.Time
		for try := range tries {
			select {
			case seq := <-asked:
				if seq != hole { // the hole before this one, for the sixth time
					t.Fatalf("packet %d is missing, and packet %d was asked for", hole, seq)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("packet %d was asked for %d times, want %d", hole, try, tries)
			}
			if try == 0 {
				first = time.Now()
			}
		}
		fastest = min(fastest, time.Since(first))
	}
	if fastest > 250*time.Millisecond {
		t.Errorf("%d requests took %s, want them 30 ms apart", tries, fastest)
	}
}

// TestARepairIsReadLongAfterItsPlace sends packets of a stream 150 late, as a
// relay without RTX repairs them, under their own numbers, and wants them read.
func TestARepairIsReadLongAfterItsPlace(t *testing.T) {
	t.Parallel()
	const late, every = 150, 256
	apply, err := NewPionSettings(PionSettingsOptions{})
	if err != nil {
		t.Fatalf("NewPionSettings: %v", err)
	}
	receiver, sender := newMediaPeer(t, apply), newMediaPeer(t, nil)
	repaired := make(chan struct{})
	receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		var newest uint16
		for n, done := 0, false; ; n++ {
			pkt, _, readErr := track.ReadRTP()
			if readErr != nil {
				return
			}
			behind := newest - pkt.SequenceNumber
			switch {
			case n == 0 || behind&0x8000 != 0:
				newest = pkt.SequenceNumber
			case behind > late/2 && !done:
				done = true
				close(repaired)
			}
		}
	})
	track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8}, "video", "olcrtc")
	if err != nil {
		t.Fatalf("NewTrackLocalStaticRTP: %v", err)
	}
	if _, err = sender.AddTrack(track); err != nil {
		t.Fatalf("AddTrack: %v", err)
	}
	negotiate(t, sender, receiver)

	write := func(seq uint16) {
		_ = track.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: seq}, Payload: []byte{0x10, 0}})
	}
	ctx := t.Context()
	go func() {
		for seq := uint16(0); ctx.Err() == nil; seq++ {
			if seq%every != 0 {
				write(seq)
			}
			if seq%every == late {
				write(seq - late)
			}
			time.Sleep(500 * time.Microsecond)
		}
	}()
	select {
	case <-repaired:
	case <-time.After(20 * time.Second):
		t.Fatalf("a packet %d behind the newest is refused", late)
	}
}

// newMediaPeer is a peer connection on this machine's own addresses, with no
// interceptors: nothing asks for what is late.
func newMediaPeer(t *testing.T, apply PionSettings) *webrtc.PeerConnection {
	t.Helper()
	var settings webrtc.SettingEngine
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	if apply != nil {
		apply(&settings)
	}
	media := &webrtc.MediaEngine{}
	if err := media.RegisterDefaultCodecs(); err != nil {
		t.Fatalf("RegisterDefaultCodecs: %v", err)
	}
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(media),
		webrtc.WithInterceptorRegistry(&interceptor.Registry{})).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("NewPeerConnection: %v", err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	return pc
}

// negotiate connects two peer connections, every candidate in the offer and
// the answer.
func negotiate(t *testing.T, offers, answers *webrtc.PeerConnection) {
	t.Helper()
	settle := func(pc *webrtc.PeerConnection, describe func() (webrtc.SessionDescription, error)) {
		t.Helper()
		desc, err := describe()
		if err != nil {
			t.Fatalf("describe: %v", err)
		}
		gathered := webrtc.GatheringCompletePromise(pc)
		if err := pc.SetLocalDescription(desc); err != nil {
			t.Fatalf("SetLocalDescription: %v", err)
		}
		select {
		case <-gathered:
		case <-time.After(10 * time.Second):
			t.Fatal("gathering timeout")
		}
	}
	settle(offers, func() (webrtc.SessionDescription, error) { return offers.CreateOffer(nil) })
	if err := answers.SetRemoteDescription(*offers.LocalDescription()); err != nil {
		t.Fatalf("SetRemoteDescription: %v", err)
	}
	settle(answers, func() (webrtc.SessionDescription, error) { return answers.CreateAnswer(nil) })
	if err := offers.SetRemoteDescription(*answers.LocalDescription()); err != nil {
		t.Fatalf("SetRemoteDescription: %v", err)
	}
}
