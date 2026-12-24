package salutejazz

import (
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/openlibrecommunity/olcrtc/internal/engine/lkdata"
)

// ai-generated: the whole file (the wire guard of the move to lkdata).

// TestSaluteJazzWireIsUnchanged pins the bytes SaluteJazz puts on its
// channels: a datagram to one participant, a reliable payload to the room,
// and a mark and an echo of the relay window.
func TestSaluteJazzWireIsUnchanged(t *testing.T) {
	marshal := func(payload []byte, topic string, dest []string, reliable bool) []byte {
		frame, err := proto.Marshal(lkdata.DataPacket(payload, topic, dest, reliable))
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	for _, tc := range []struct {
		name, want string
		got        []byte
	}{
		{"datagram", "08012a07373730303737311218120178220a6f6c637274632e756470320737373030373731", marshal([]byte("x"), "olcrtc.udp", []string{"7700771"}, false)},
		{"reliable", "1203120179", marshal([]byte("y"), "", nil, true)},
		{"mark", "0101000000000000100000030000", lkdata.WindowFrame{Kind: lkdata.WindowMark, Counter: 4096, Window: 196608}.Encode()},
		{"echo", "0102000000000000100000030000", lkdata.WindowFrame{Kind: lkdata.WindowEcho, Counter: 4096, Window: 196608}.Encode()},
	} {
		if got := hex.EncodeToString(tc.got); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.name, got, tc.want)
		}
	}
}
