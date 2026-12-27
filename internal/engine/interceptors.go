package engine

import (
	"time"

	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/hostprofile"
)

const (
	// constrainedNackResponderSize is how many sent packets pion keeps a copy
	// of, per outgoing stream, to answer a NACK with. pion's default is 1024,
	// each held in a full-MTU buffer whether the packet filled it or not:
	// 2 MB at the upload peak of the phone profile, the single largest item
	// in that burst. The data on our tracks is KCP, which retransmits on its
	// own, so an answered NACK only ever saves KCP a round trip. 256 packets
	// are the newest 80 ms of a full lane, which writes 3200 a second: enough
	// for a relay up to 50 ms of round trip away, and the losses in front of
	// one further off are KCP's. Must be one of the powers of two nack accepts.
	constrainedNackResponderSize = 256

	// nackInterval is how often this side asks the relay for the packets that
	// are missing. pion's default of 100 ms is a repair 50 ms late before the
	// round trip has begun, and KCP, which waits a round trip and as much
	// again, had resent the frame by the time it came. A browser asks at once
	// and looks again every 20 ms.
	//
	// ai-generated: nackInterval and nackTries.
	nackInterval = 30 * time.Millisecond
	// nackTries is how many times one packet is asked for. pion asks every
	// interval whether or not an answer can be back yet, and never hears of
	// one that comes over RTX: every try is made there. So this is what bounds
	// the copies a relay that answers each of them sends, and the tries after
	// the first are for a request or a repair that was lost itself.
	nackTries = 5
	// srtpReplayWindow is how many packets late a packet may come. pion's
	// default is 64, and a relay that has no RTX sends a repair under the
	// lost packet's own number: at a full lane's 3000 packets a second it was
	// refused as a replay 20 ms after the gap.
	//
	// ai-generated: the constant.
	srtpReplayWindow = 1024
)

// NackResponderOptions returns what a pion NACK responder is built with: the
// default history on a server, and the constrained profile's smaller one on a
// phone. A responder answers the relay's retransmission requests, which is how
// a lossy uplink is repaired; the note above says what the history costs.
//
// ai-generated: this function (olcrtc#14).
func NackResponderOptions() []nack.ResponderOption {
	if !hostprofile.BuffersAreConstrained() {
		return nil
	}
	return []nack.ResponderOption{nack.ResponderSize(constrainedNackResponderSize)}
}

// DefaultInterceptorOptions returns what an engine passes to
// [webrtc.RegisterDefaultInterceptorsWithOptions]: a NACK generator that asks
// soon enough for the repair to be of use and, on the constrained profile, a
// NACK responder that keeps a fraction of the default's packet copies. Same
// interceptor set either way.
func DefaultInterceptorOptions() []webrtc.InterceptorOption {
	opts := []webrtc.InterceptorOption{webrtc.WithNackGeneratorOptions(
		nack.GeneratorInterval(nackInterval), nack.GeneratorMaxNacksPerPacket(nackTries),
	)}
	if hostprofile.BuffersAreConstrained() {
		opts = append(opts, webrtc.WithNackResponderOptions(nack.ResponderSize(constrainedNackResponderSize)))
	}
	return opts
}
