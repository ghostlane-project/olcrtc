package bitrix24

// ai-generated: the whole file.

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"testing"
)

// The vectors are the signalling's contract for a second implementation: the
// Go tables below are written to testdata and checked in. Every value is made
// up.

var writeVectors = flag.Bool("olcrtc.write-bitrix24-vectors", false,
	"write testdata/bitrix24_signal.json from the tables instead of checking it")

const vectorFile = "testdata/bitrix24_signal.json"

type decodedRow struct {
	In   string      `json:"in"`
	Want serverFrame `json:"want"`
}

//nolint:tagliatelle // the service's camelCase wire names
type signalVectors struct {
	MediaURL string            `json:"mediaServerUrl"`
	RoomData string            `json:"roomData"`
	URL      string            `json:"signalUrl"`
	Client   map[string]string `json:"clientFrames"`
	Server   []decodedRow      `json:"serverFrames"`
}

func buildVectors(t *testing.T) signalVectors {
	t.Helper()
	v := signalVectors{
		MediaURL: fakeMediaURL, RoomData: fakeRoomData, URL: testURL(t),
		Client: map[string]string{
			"offer":   string(encodeOffer(fakeSDP)),
			"answer":  string(encodeAnswer(fakeSDP)),
			"trickle": string(encodeTrickle(fakeInit(), targetPublisher)),
			"ping":    string(encodePing(1700000000000)),
		},
	}
	for _, row := range decodeRows() {
		got, err := decodeFrame([]byte(row.in))
		if err != nil {
			t.Fatal(err)
		}
		v.Server = append(v.Server, decodedRow{In: row.in, Want: got})
	}
	return v
}

func TestSignalVectors(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(buildVectors(t)); err != nil {
		t.Fatal(err)
	}
	if *writeVectors {
		if err := os.WriteFile(vectorFile, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	have, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(have, buf.Bytes()) {
		t.Fatalf("%s is not what the tables write: rerun with -olcrtc.write-bitrix24-vectors", vectorFile)
	}
}
