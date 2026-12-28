package bitrix24

// ai-generated: the whole file.

// The in-process media server: the frames of codec.go over TLS, real pion peer
// connections on loopback, and data packets relayed between participants by
// destination.

import (
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livekit/protocol/livekit"
	"github.com/pion/webrtc/v4"
	"google.golang.org/protobuf/proto"

	"github.com/openlibrecommunity/olcrtc/internal/engine/lkdata"
)

const hostIdentity = "7700770"

// loopback keeps ICE on 127.0.0.1: the build box refuses UDP between some of
// its other addresses.
func loopback(s *webrtc.SettingEngine) {
	s.SetIncludeLoopbackCandidate(true)
	s.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	s.SetIPFilter(net.IP.IsLoopback)
}

// roomData is the join data the fake reads an identity out of. A tag tells two
// holders of one identity apart.
func roomData(identity, tag string) string {
	return fakeRoomData + "." + identity + "." + tag
}

type seenChannel struct {
	label          string
	ordered        bool
	maxRetransmits *uint16
}

type fakeSFU struct {
	dialer *websocket.Dialer

	mu    sync.Mutex
	conns []*fakeConn
	// seq counts the connections of each identity.
	seq      map[string]int
	notFound int
	upgrades int
	replaced map[string]int
	offers   []string
	channels []seenChannel

	pingInterval, pingTimeout int
	// talks makes every connection say something five times a second.
	talks bool
	// ice is the ICE servers the next joins name.
	ice []any
	// channelsAfter is how long after the subscriber is connected its two
	// channels are made; zero makes them with the offer.
	channelsAfter time.Duration
	// closing turns new connections away; serving is the ones being served.
	closing bool
	serving sync.WaitGroup
}

type fakeConn struct {
	fake                *fakeSFU
	ws                  *websocket.Conn
	writeMu             sync.Mutex
	data, identity, sid string

	mu       sync.Mutex
	pub, sub *webrtc.PeerConnection
	subRel   *webrtc.DataChannel
	subLossy *webrtc.DataChannel
	pubWait  []webrtc.ICECandidateInit
	subWait  []webrtc.ICECandidateInit
	gone     bool

	silent, kept atomic.Bool
}

func newFakeSFU(t *testing.T) *fakeSFU {
	t.Helper()
	f := &fakeSFU{seq: map[string]int{}, replaced: map[string]int{}, pingInterval: 5, pingTimeout: 15}
	f.dialer = tlsServer(t, http.HandlerFunc(f.serve))
	t.Cleanup(f.shutdown)
	return f
}

// shutdown ends every connection and waits for the last one to be served: the
// test server does not wait for a websocket, and one still being answered
// would run on in the next test.
func (f *fakeSFU) shutdown() {
	f.mu.Lock()
	f.closing = true
	f.mu.Unlock()
	f.closeAll()
	f.serving.Wait()
	// Peer connections made while the connections were being closed.
	f.closeAll()
}

func (f *fakeSFU) closeAll() {
	f.mu.Lock()
	conns := slices.Clone(f.conns)
	f.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

// begin counts one connection in, unless the fake is shutting down.
func (f *fakeSFU) begin() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closing {
		return false
	}
	f.serving.Add(1)
	return true
}

func (f *fakeSFU) isClosing() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closing
}

func (f *fakeSFU) refuseUpgrades(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notFound = n
}

func (f *fakeSFU) dials() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.upgrades
}

// joined is how many connections identity has made.
func (f *fakeSFU) joined(identity string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq[identity]
}

func (f *fakeSFU) live(identity string) *fakeConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range slices.Backward(f.conns) {
		if c.identity == identity && !c.isGone() {
			return c
		}
	}
	return nil
}

// subscribed reports whether both channels toward identity are open.
func (f *fakeSFU) subscribed(identity string) bool {
	c := f.live(identity)
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return channelOpen(c.subRel) && channelOpen(c.subLossy)
}

func channelOpen(dc *webrtc.DataChannel) bool {
	return dc != nil && dc.ReadyState() == webrtc.DataChannelStateOpen
}

func (f *fakeSFU) publisherSeen() ([]string, []seenChannel) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.offers), slices.Clone(f.channels)
}

func (f *fakeSFU) admit(ws *websocket.Conn, data string) (*fakeConn, *fakeConn, []*fakeConn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	identity := strings.Split(data, ".")[1]
	f.seq[identity]++
	sid := "PA_" + identity
	if n := f.seq[identity]; n > 1 {
		sid += string("abcdefghijklmnopqrstuvwxyz"[(n-1)%26])
	}
	c := &fakeConn{fake: f, ws: ws, data: data, identity: identity, sid: sid}
	var old *fakeConn
	var others []*fakeConn
	for _, other := range f.conns {
		switch {
		case other.isGone():
		case other.identity == identity:
			old = other
			f.replaced[other.data]++
		default:
			others = append(others, other)
		}
	}
	f.conns = append(f.conns, c)
	return c, old, others
}

func (f *fakeSFU) serve(w http.ResponseWriter, r *http.Request) {
	if !f.begin() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer f.serving.Done()
	f.mu.Lock()
	f.upgrades++
	refuse := f.notFound > 0
	if refuse {
		f.notFound--
	}
	f.mu.Unlock()
	if refuse {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ws, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c, old, others := f.admit(ws, r.URL.Query().Get("roomData"))
	if f.isClosing() {
		c.close()
		return
	}
	if old != nil {
		old.send(map[string]any{"leave": map[string]any{
			"reason": "SIGNALING_SESSION_REPLACED", "canReconnect": false}})
		old.goodbye()
		old.close()
	}
	c.welcome(others)
	go c.chat()
	for _, other := range others {
		other.send(joinedFrame(c.identity, c.sid))
	}
	c.offerSubscriber()
	c.read()
}

func joinedFrame(identity, sid string) map[string]any {
	return map[string]any{"participantJoined": map[string]any{
		"participant": map[string]any{"userId": identity, "sid": sid}}}
}

func (c *fakeConn) welcome(others []*fakeConn) {
	list := make([]lkdata.Participant, 0, len(others))
	for _, o := range others {
		list = append(list, lkdata.Participant{SID: o.sid, Identity: o.identity, State: "ACTIVE"})
	}
	c.fake.mu.Lock()
	interval, timeout := c.fake.pingInterval, c.fake.pingTimeout
	ice := append([]any{}, c.fake.ice...)
	c.fake.mu.Unlock()
	c.send(map[string]any{"joinResponse": map[string]any{}})
	c.send(map[string]any{"join": map[string]any{
		"participant":       map[string]any{"identity": c.identity, "sid": c.sid},
		"otherParticipants": list, "iceServers": ice,
		"pingInterval": interval, "pingTimeout": timeout,
	}})
}

func (c *fakeConn) send(v any) {
	if c.silent.Load() {
		return
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.ws.WriteMessage(websocket.TextMessage, raw)
}

func (c *fakeConn) goodbye() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.ws.WriteMessage(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
}

func (c *fakeConn) isGone() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gone
}

func (c *fakeConn) close() {
	c.mu.Lock()
	c.gone = true
	pub, sub := c.pub, c.sub
	c.mu.Unlock()
	_ = c.ws.Close()
	for _, pc := range []*webrtc.PeerConnection{pub, sub} {
		if pc != nil {
			_ = pc.Close()
		}
	}
}

// peer builds one server side peer connection trickling under target; the
// publisher's frames carry none.
func (c *fakeConn) peer(target string) *webrtc.PeerConnection {
	settings := webrtc.SettingEngine{}
	loopback(&settings)
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil
	}
	pc.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil {
			return
		}
		raw, err := json.Marshal(cand.ToJSON())
		if err != nil {
			return
		}
		body := map[string]any{"candidateInit": string(raw)}
		if target != "" {
			body["target"] = target
		}
		c.send(map[string]any{"trickle": body})
	})
	return pc
}

func (c *fakeConn) offerSubscriber() {
	pc := c.peer(targetSubscriber)
	if pc == nil {
		return
	}
	c.fake.mu.Lock()
	after := c.fake.channelsAfter
	c.fake.mu.Unlock()
	c.mu.Lock()
	c.sub = pc
	c.mu.Unlock()
	if after == 0 {
		c.channelsDown(pc)
	} else {
		// The offer still has to carry a data section.
		if _, err := pc.CreateDataChannel("_other", nil); err != nil {
			return
		}
		pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
			if state == webrtc.PeerConnectionStateConnected {
				time.AfterFunc(after, func() { c.channelsDown(pc) })
			}
		})
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil || pc.SetLocalDescription(offer) != nil {
		return
	}
	c.send(map[string]any{"offer": map[string]any{"type": "offer", "sdp": offer.SDP}})
}

// channelsDown makes the two channels toward the participant. It learns of
// each at once, so whoever asks for them here waits until both are made.
func (c *fakeConn) channelsDown(pc *webrtc.PeerConnection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rel, err := pc.CreateDataChannel(lkdata.LabelReliable, nil)
	if err != nil {
		return
	}
	lossy, err := pc.CreateDataChannel(lkdata.LabelLossy, nil)
	if err != nil {
		return
	}
	c.subRel, c.subLossy = rel, lossy
}

//nolint:tagliatelle // the service's camelCase wire names
type fakeIn struct {
	Offer   *sdpBody    `json:"offer"`
	Answer  *sdpBody    `json:"answer"`
	Trickle *trickleOut `json:"trickle"`
	Ping    *pingBody   `json:"pingReq"`
}

func (c *fakeConn) read() {
	defer func() {
		if !c.kept.Load() {
			c.close()
		}
	}()
	for {
		_, raw, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		var in fakeIn
		if json.Unmarshal(raw, &in) != nil {
			continue
		}
		c.handle(in)
	}
}

func (c *fakeConn) handle(in fakeIn) {
	switch {
	case in.Offer != nil:
		c.answerPublisher(in.Offer.SDP)
	case in.Answer != nil:
		c.takeAnswer(in.Answer.SDP)
	case in.Trickle != nil:
		c.takeCandidate(*in.Trickle)
	case in.Ping != nil:
		c.pong(in.Ping.Timestamp)
	}
}

func (c *fakeConn) pong(at int64) {
	stamp := strconv.FormatInt(at, 10)
	c.send(map[string]any{"pongResp": map[string]any{"timestamp": stamp, "lastPingTimestamp": stamp}})
}

func (c *fakeConn) answerPublisher(sdp string) {
	c.fake.mu.Lock()
	c.fake.offers = append(c.fake.offers, sdp)
	c.fake.mu.Unlock()
	pc := c.peer("")
	if pc == nil {
		return
	}
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		c.fake.mu.Lock()
		c.fake.channels = append(c.fake.channels,
			seenChannel{label: dc.Label(), ordered: dc.Ordered(), maxRetransmits: dc.MaxRetransmits()})
		c.fake.mu.Unlock()
		dc.OnMessage(func(msg webrtc.DataChannelMessage) { c.fake.forward(c, msg.Data) })
	})
	c.mu.Lock()
	c.pub = pc
	c.mu.Unlock()
	if pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sdp}) != nil {
		return
	}
	for _, cand := range c.pubWait {
		_ = pc.AddICECandidate(cand)
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil || pc.SetLocalDescription(answer) != nil {
		return
	}
	c.send(map[string]any{"answer": map[string]any{"type": "answer", "sdp": answer.SDP}})
}

func (c *fakeConn) takeAnswer(sdp string) {
	if c.sub == nil || c.sub.SetRemoteDescription(
		webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sdp}) != nil {
		return
	}
	for _, cand := range c.subWait {
		_ = c.sub.AddICECandidate(cand)
	}
}

func (c *fakeConn) takeCandidate(t trickleOut) {
	var cand webrtc.ICECandidateInit
	if json.Unmarshal([]byte(t.CandidateInit), &cand) != nil {
		return
	}
	pc, wait := c.pub, &c.pubWait
	if t.Target == targetSubscriber {
		pc, wait = c.sub, &c.subWait
	}
	if pc == nil || pc.RemoteDescription() == nil {
		*wait = append(*wait, cand)
		return
	}
	_ = pc.AddICECandidate(cand)
}

// forward relays one packet, stamped as LiveKit 1.5.3 stamps it.
func (f *fakeSFU) forward(from *fakeConn, frame []byte) {
	var packet livekit.DataPacket
	if proto.Unmarshal(frame, &packet) != nil {
		return
	}
	user := packet.GetUser()
	if user == nil {
		return
	}
	user.ParticipantIdentity = from.identity //nolint:staticcheck // 1.5.3 wire
	user.ParticipantSid = from.sid           //nolint:staticcheck // 1.5.3 wire
	packet.ParticipantIdentity = from.identity
	dest := user.GetDestinationIdentities() //nolint:staticcheck // 1.5.3 wire
	out, err := proto.Marshal(&packet)
	if err != nil {
		return
	}
	lossy := packet.GetKind() == livekit.DataPacket_LOSSY //nolint:staticcheck // 1.5.3 wire
	f.mu.Lock()
	conns := slices.Clone(f.conns)
	f.mu.Unlock()
	for _, c := range conns {
		if c == from || c.isGone() || (len(dest) > 0 && !slices.Contains(dest, c.identity)) {
			continue
		}
		c.mu.Lock()
		dc := c.subRel
		if lossy {
			dc = c.subLossy
		}
		c.mu.Unlock()
		if channelOpen(dc) {
			_ = dc.Send(out)
		}
	}
}

// chat keeps the socket talking, so that only going silent makes it silent.
func (c *fakeConn) chat() {
	c.fake.mu.Lock()
	talks := c.fake.talks
	c.fake.mu.Unlock()
	for talks && !c.isGone() {
		c.send(map[string]any{"speakersChanged": map[string]any{}})
		time.Sleep(200 * time.Millisecond)
	}
}

func (f *fakeSFU) chatter() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.talks = true
}

// timing is the ping interval and timeout of the next joins, in seconds.
func (f *fakeSFU) timing(interval, timeout int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pingInterval, f.pingTimeout = interval, timeout
}

func (f *fakeSFU) replacements(data string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.replaced[data]
}

// closeSocket drops the signalling; a kept connection only says goodbye.
func (c *fakeConn) closeSocket() {
	if c.kept.Load() {
		c.goodbye()
		return
	}
	_ = c.ws.Close()
}

// keep makes the fake hold the connection after the client has left it.
func (c *fakeConn) keep() { c.kept.Store(true) }

func (c *fakeConn) sendLeave(reason string) {
	c.send(map[string]any{"leave": map[string]any{"reason": reason, "canReconnect": false}})
}

// goSilent stops every frame, pongs included.
func (c *fakeConn) goSilent() { c.silent.Store(true) }

// peers is the connection's two peer connections.
func (c *fakeConn) peers() []*webrtc.PeerConnection {
	c.mu.Lock()
	defer c.mu.Unlock()
	return []*webrtc.PeerConnection{c.pub, c.sub}
}

// failICE stops answering ICE without a word, and leaves the signalling up.
func (c *fakeConn) failICE() {
	for _, pc := range c.peers() {
		if pc != nil {
			_ = pc.SCTP().Transport().ICETransport().Stop()
		}
	}
}

// closePeers closes the peer connections, which the client is told over DTLS,
// and leaves the signalling up.
func (c *fakeConn) closePeers() {
	for _, pc := range c.peers() {
		if pc != nil {
			_ = pc.Close()
		}
	}
}

func (c *fakeConn) sendLeft(identity, sid string) {
	c.send(map[string]any{"participantLeft": map[string]any{"userId": identity, "sid": sid}})
}

func (f *fakeSFU) others(identity string) []*fakeConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*fakeConn
	for _, c := range f.conns {
		if c.identity != identity && !c.isGone() {
			out = append(out, c)
		}
	}
	return out
}

// participantGone tells the others that identity left.
func (f *fakeSFU) participantGone(identity string) {
	sid := "PA_" + identity
	if c := f.live(identity); c != nil {
		sid = c.sid
	}
	for _, c := range f.others(identity) {
		c.sendLeft(identity, sid)
	}
}

// participantBack tells the others that identity came back under a new sid,
// and nothing of the old one.
func (f *fakeSFU) participantBack(identity string) {
	f.mu.Lock()
	f.seq[identity]++
	sid := "PA_" + identity + string("abcdefghijklmnopqrstuvwxyz"[(f.seq[identity]-1)%26])
	f.mu.Unlock()
	for _, c := range f.others(identity) {
		c.send(joinedFrame(identity, sid))
	}
}

func (f *fakeSFU) iceServers(servers ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ice = servers
}
