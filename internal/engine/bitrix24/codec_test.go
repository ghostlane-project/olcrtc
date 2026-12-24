package bitrix24

// ai-generated: the whole file.

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/engine/lkdata"
)

const (
	fakeMediaURL  = "wss://media.example.test/rtc"
	fakeRoomData  = "cm9vbS1kYXRhLWV4YW1wbGU"
	fakeSDP       = "v=0\r\n"
	fakeCandidate = "candidate:1 1 udp 2122260223 192.0.2.10 50000 typ host"
)

func TestSignalURLIsBuiltInTheReferenceOrder(t *testing.T) {
	t.Parallel()
	got, err := signalURL(fakeMediaURL, fakeRoomData)
	want := "wss://media.example.test/rtc?auto_subscribe=1&sdk=js&version=1.6.7&protocol=8" +
		"&roomData=cm9vbS1kYXRhLWV4YW1wbGU&clientVersion=1.0.0&clientPlatform=web"
	if err != nil || got != want {
		t.Fatalf("signalURL = %q, %v; want %q", got, err, want)
	}
	for _, bad := range []string{"https://media.example.test/rtc", fakeMediaURL + "?x=1"} {
		if _, err := signalURL(bad, fakeRoomData); err == nil {
			t.Errorf("signalURL accepted %q", bad)
		}
	}
}

func fakeInit() webrtc.ICECandidateInit {
	mid, index := "0", uint16(0)
	return webrtc.ICECandidateInit{Candidate: fakeCandidate, SDPMid: &mid, SDPMLineIndex: &index}
}

func TestClientFramesAreTheReferenceText(t *testing.T) {
	t.Parallel()
	rows := []struct {
		got  []byte
		want string
	}{
		{encodeOffer(fakeSDP), `{"offer":{"type":"offer","sdp":"v=0\r\n"}}`},
		{encodeAnswer(fakeSDP), `{"answer":{"type":"answer","sdp":"v=0\r\n"}}`},
		{encodeTrickle(fakeInit(), targetPublisher), `{"trickle":{"candidateInit":"{\"candidate\":\"` + fakeCandidate +
			`\",\"sdpMid\":\"0\",\"sdpMLineIndex\":0,\"usernameFragment\":null}","target":"PUBLISHER"}}`},
		{encodePing(1700000000000), `{"pingReq":{"timestamp":1700000000000,"rtt":0}}`},
	}
	for _, row := range rows {
		if string(row.got) != row.want {
			t.Errorf("frame = %s\nwant    %s", row.got, row.want)
		}
	}
}

const joinFrame = `{"join":{"participant":{"identity":"7700770","sid":"PA_7700770"},` +
	`"otherParticipants":[{"identity":"7700771","sid":"PA_7700771","state":"ACTIVE"}],` +
	`"iceServers":[{"urls":["turn:192.0.2.10:3478?transport=udp"],"username":"u1","credential":"c1"},` +
	`{"urls":["turns:turn.example.test:443?transport=tcp"],"username":"u1","credential":"c1"}],` +
	`"pingInterval":5,"pingTimeout":15}}`

func wantJoin() *joinInfo {
	return &joinInfo{
		Identity: "7700770", SID: "PA_7700770",
		Others: []lkdata.Participant{{SID: "PA_7700771", Identity: "7700771", State: "ACTIVE"}},
		ICEServers: []webrtc.ICEServer{
			{URLs: []string{"turn:192.0.2.10:3478?transport=udp"}, Username: "u1", Credential: "c1"},
			{URLs: []string{"turns:turn.example.test:443?transport=tcp"}, Username: "u1", Credential: "c1"},
		},
		PingInterval: 5 * time.Second, PingTimeout: 15 * time.Second,
	}
}

func candidate(target string, final bool) *trickleInfo {
	init := fakeInit()
	return &trickleInfo{Target: target, Candidate: &init, Final: final}
}

func trickleFrame(target string) string {
	return `{"trickle":{"candidateInit":"{\"candidate\":\"` + fakeCandidate +
		`\",\"sdpMid\":\"0\",\"sdpMLineIndex\":0}"` + target + `}}`
}

func joinedOne(sid, identity, state string) []lkdata.Participant {
	return []lkdata.Participant{{SID: sid, Identity: identity, State: state}}
}

type decodeRow struct {
	name string
	in   string
	want serverFrame
}

func decodeRows() []decodeRow {
	offer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: fakeSDP}
	answer := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: fakeSDP}
	return []decodeRow{
		{"joinResponse", `{"joinResponse":{"room":{}}}`, serverFrame{Kind: frameUnknown, Key: "joinResponse"}},
		{"join", joinFrame, serverFrame{Kind: frameJoin, Join: wantJoin()}},
		{"offer", `{"offer":{"type":"offer","sdp":"v=0\r\n"}}`, serverFrame{Kind: frameOffer, SDP: &offer}},
		{"answer", `{"answer":{"type":"answer","sdp":"v=0\r\n"}}`, serverFrame{Kind: frameAnswer, SDP: &answer}},
		{"trickle subscriber", trickleFrame(`,"target":"SUBSCRIBER"`),
			serverFrame{Kind: frameTrickle, Trickle: candidate(targetSubscriber, false)}},
		{"trickle one", trickleFrame(`,"target":1`),
			serverFrame{Kind: frameTrickle, Trickle: candidate(targetSubscriber, false)}},
		{"trickle publisher", trickleFrame(""),
			serverFrame{Kind: frameTrickle, Trickle: candidate(targetPublisher, false)}},
		{"trickle last", trickleFrame(`,"final":true`),
			serverFrame{Kind: frameTrickle, Trickle: candidate(targetPublisher, true)}},
		{"trickle final alone", `{"trickle":{"final":true}}`,
			serverFrame{Kind: frameTrickle, Trickle: &trickleInfo{Target: targetPublisher, Final: true}}},
		{"joined", `{"participantJoined":{"participant":{"userId":"7700771","sid":"PA_7700771"}}}`,
			serverFrame{Kind: frameUpdate, Participants: joinedOne("PA_7700771", "7700771", "ACTIVE")}},
		{"left", `{"participantLeft":{"userId":"7700771","sid":"PA_7700771"}}`,
			serverFrame{Kind: frameUpdate, Participants: joinedOne("PA_7700771", "7700771", lkdata.StateDisconnected)}},
		{"leave", `{"leave":{"reason":"SIGNALING_SESSION_REPLACED","canReconnect":false}}`,
			serverFrame{Kind: frameLeave, Reason: "SIGNALING_SESSION_REPLACED"}},
		{"leave with a name", `{"leave":{"reason":"kicked by Guest","canReconnect":false}}`,
			serverFrame{Kind: frameLeave}},
		{"pong", `{"pongResp":{"timestamp":"1","lastPingTimestamp":"1"}}`, serverFrame{Kind: framePong}},
		{"speakers", `{"speakersChanged":{}}`, serverFrame{Kind: frameUnknown, Key: "speakersChanged"}},
		{"reconnected", `{"participantReconnected":{"userId":"7700770"}}`,
			serverFrame{Kind: frameUnknown, Key: "participantReconnected"}},
		{"odd key", `{"7700770":{}}`, serverFrame{Kind: frameUnknown}},
	}
}

func TestServerFramesDecode(t *testing.T) {
	t.Parallel()
	for _, row := range decodeRows() {
		got, err := decodeFrame([]byte(row.in))
		if err != nil || !reflect.DeepEqual(got, row.want) {
			t.Errorf("%s: %+v, %v\nwant %+v", row.name, got, err, row.want)
		}
	}
	for _, bad := range []string{`{"offer":{},"answer":{}}`, `[]`, `not json`, `{}`, `{"join":[]}`,
		trickleFrame(`,"target":"OTHER"`)} {
		if _, err := decodeFrame([]byte(bad)); err == nil {
			t.Errorf("decodeFrame accepted %s", strings.ReplaceAll(bad, "\n", " "))
		}
	}
}
