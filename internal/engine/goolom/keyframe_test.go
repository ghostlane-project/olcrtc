package goolom

import (
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
)

// The SFU asks for a keyframe when a track begins and when somebody comes to
// watch it. A transport hears of it from the engine, since it sends hardly any
// of its own accord.
func TestTheRelaysKeyframeRequestReachesTheTransport(t *testing.T) {
	s := newTestSession()
	var session any = s
	if sparing, ok := session.(engine.KeyframeSparing); !ok || !sparing.SparesKeyframes() {
		t.Fatal("the engine must say that its relay takes few keyframes")
	}
	source, ok := session.(engine.KeyframeRequestSource)
	if !ok {
		t.Fatal("the engine must report the relay's keyframe requests")
	}
	asked := make(chan struct{}, 1)
	source.SetKeyframeRequestHandler(func() {
		select {
		case asked <- struct{}{}:
		default:
		}
	})

	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "olcrtc")
	if err != nil {
		t.Fatal(err)
	}
	s.StoreVideoTrack(track)
	if err = s.setupPeerConnections(webrtc.Configuration{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.closePeerConns)
	relay, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relay.Close() })
	published := make(chan webrtc.SSRC, 1)
	relay.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { published <- remote.SSRC() })
	connect(t, s.pubPC(), relay)

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				_ = track.WriteSample(media.Sample{Data: []byte{0x30, 1, 0, 0x9d, 1, 0x2a}, Duration: time.Millisecond})
			}
		}
	}()
	deadline := time.After(20 * time.Second)
	var ssrc webrtc.SSRC
	select {
	case ssrc = <-published:
	case <-deadline:
		t.Fatal("the relay never saw the track")
	}
	for {
		_ = relay.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(ssrc)}})
		select {
		case <-asked:
			return
		case <-time.After(50 * time.Millisecond):
		case <-deadline:
			t.Fatal("the request never reached the handler")
		}
	}
}

func connect(t *testing.T, from, to *webrtc.PeerConnection) {
	t.Helper()
	describe := func(pc *webrtc.PeerConnection, write func() (webrtc.SessionDescription, error)) webrtc.SessionDescription {
		t.Helper()
		gathered := webrtc.GatheringCompletePromise(pc)
		described, err := write()
		if err == nil {
			err = pc.SetLocalDescription(described)
		}
		if err != nil {
			t.Fatal(err)
		}
		<-gathered
		return *pc.LocalDescription()
	}
	offer := describe(from, func() (webrtc.SessionDescription, error) { return from.CreateOffer(nil) })
	if err := to.SetRemoteDescription(offer); err != nil {
		t.Fatal(err)
	}
	answer := describe(to, func() (webrtc.SessionDescription, error) { return to.CreateAnswer(nil) })
	if err := from.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}
}
