package vp8channel

import (
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// ai-generated: the whole file.

// stampedTrack is a bound track of a transport that keeps the time of every
// frame it is given.
type stampedTrack struct{ stamps []uint32 }

func (s *stampedTrack) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		PayloadType:        96,
	}}
}
func (s *stampedTrack) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return nil }
func (s *stampedTrack) SSRC() webrtc.SSRC                                      { return 1 }
func (s *stampedTrack) SSRCRetransmission() webrtc.SSRC                        { return 0 }
func (s *stampedTrack) SSRCForwardErrorCorrection() webrtc.SSRC                { return 0 }
func (s *stampedTrack) WriteStream() webrtc.TrackLocalWriter                   { return s }
func (s *stampedTrack) ID() string                                             { return "stamped" }
func (s *stampedTrack) RTCPReader() interceptor.RTCPReader                     { return nil }
func (s *stampedTrack) Write(b []byte) (int, error)                            { return len(b), nil }

func (s *stampedTrack) WriteRTP(header *rtp.Header, payload []byte) (int, error) {
	if header.Marker {
		s.stamps = append(s.stamps, header.Timestamp)
	}
	return len(payload), nil
}

// Ten minutes of a room of five with a download each, whose server writes ten
// frames a tick: every frame has a time of its own, and all of them together
// take no time to speak of, so that none is ever ahead of the clock.
func TestAFramesTimeIsItsOwnAndNeverAheadOfTheClock(t *testing.T) {
	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "stream")
	if err != nil {
		t.Fatal(err)
	}
	seen := &stampedTrack{}
	if _, err := track.Bind(seen); err != nil {
		t.Fatal(err)
	}
	tr := &streamTransport{track: track, frameInterval: time.Second / 60}
	const frames = 10 * 60 * 60 * 10
	hdr := testEpochHdr(1)
	for i := range frames {
		write := tr.writeSampleLocked
		if i%100 == 0 {
			write = tr.writeKeyframeLocked
		}
		if !write(hdr[:]) {
			t.Fatalf("frame %d was not written", i)
		}
	}
	if len(seen.stamps) != frames {
		t.Fatalf("%d frames, want %d", len(seen.stamps), frames)
	}
	for i := 1; i < frames; i++ {
		if step := seen.stamps[i] - seen.stamps[i-1]; step < 1 || step > 2 {
			t.Fatalf("frame %d is %d ticks after the one before", i, step)
		}
	}
	if went := time.Duration(seen.stamps[frames-1]-seen.stamps[0]) * time.Second / 90000; went > 5*time.Second {
		t.Fatalf("ten minutes of frames say they took %s", went)
	}
}
