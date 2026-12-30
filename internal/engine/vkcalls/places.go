package vkcalls

import (
	"bytes"
	"encoding/binary"
	"strings"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

// A consumer's places. The SFU forwards the cameras a layout lists, at most
// consumerPlaces at a time, and a camera's place is taken until a layout
// stops it: the participant's leaving does not free it. A server that stops
// nothing hears the first consumerPlaces visitors of its conversation and
// nobody after them, while the connection and every report on it read well
// (live 2026-12-30, two and a half days into a conversation). So a hang-up
// gives the places of its participant back.

const (
	// leftMemory is how long a hung-up participant is remembered. A camera
	// asked for just before the hang-up is named within a round trip of it.
	leftMemory = time.Minute

	// noPlacesAge is how old a connection must be for a refused place to end
	// it (see onCommandReply): a new one has every place free, so an SFU that
	// refuses it one will refuse the next as well.
	noPlacesAge = 10 * time.Minute

	// noAvailableTracks is the code of a refused place in a layout's answer.
	noAvailableTracks = 1

	reasonNoPlaces = "no_places"
)

// commandChannel is what the engine uses of the producerCommand channel.
type commandChannel interface {
	Send(data []byte) error
	ReadyState() webrtc.DataChannelState
	BufferedAmount() uint64
}

// self is this consumer's participant id.
func (gen *generation) self() string {
	if gen.signal == nil {
		return ""
	}
	return gen.signal.Self()
}

// subscribeAll sends the update-display-layout producer command for every
// registry stream and for the camera of everyone the registry does not name
// yet. The SFU forwards exactly what the layout lists; without it nothing
// flows (spike hybrid-03…11).
func (gen *generation) subscribeAll() {
	gen.layoutMu.Lock()
	defer gen.layoutMu.Unlock()
	gen.registryMu.Lock()
	entries := layoutEntries(gen.registry, gen.participantList())
	sequence := gen.takeSeq()
	gen.registryMu.Unlock()
	gen.sendLayout(sequence, entries)
}

// giveBack drops a hung-up participant from the subscription and stops its
// streams, which frees their places. Whoever is in the conversation and has no
// place yet - it was full when they came - is asked for again.
func (gen *generation) giveBack(participant string) {
	gen.layoutMu.Lock()
	gen.sendLayout(gen.removeStream(participant))
	gen.layoutMu.Unlock()
	if gen.someoneWaits() {
		gen.subscribeAll()
	}
}

// someoneWaits says whether the SFU has named no camera yet for one of the
// participants.
func (gen *generation) someoneWaits() bool {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	for id := range gen.participants {
		if _, named := gen.registry[cameraKey(id)]; !named {
			return true
		}
	}
	return false
}

// sendLayout sends one update-display-layout command under the number that was
// taken together with its entries; the caller holds layoutMu.
func (gen *generation) sendLayout(sequence int, entries []LayoutEntry) {
	if len(entries) == 0 {
		return
	}
	frame, err := EncodeLayout(sequence, entries)
	if err != nil {
		logger.Debugf("vkcalls: layout encode: %v", err)
		return
	}
	if gen.command == nil || gen.command.ReadyState() != webrtc.DataChannelStateOpen {
		return
	}
	if err := gen.command.Send(frame); err != nil {
		logger.Debugf("vkcalls: layout send: %v", err)
		return
	}
	if entries[0].Stop {
		logger.Debugf("vkcalls: layout %d stops %d streams", sequence, len(entries))
		return
	}
	logger.Debugf("vkcalls: layout %d sent for %d streams", sequence, len(entries))
}

// noteParticipant records another participant and says whether it is new.
func (gen *generation) noteParticipant(id string) bool {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	if gen.participants[id] {
		return false
	}
	if gen.participants == nil {
		gen.participants = map[string]bool{}
	}
	gen.participants[id] = true
	delete(gen.left, id)
	return true
}

// participantList is the participants noted so far; the caller holds
// registryMu.
func (gen *generation) participantList() []string {
	out := make([]string, 0, len(gen.participants))
	for id := range gen.participants {
		out = append(out, id)
	}
	return out
}

// nameStreams folds a registry frame in. A stream of one who has just left is
// not kept: listing it would take a place nobody gives back.
func (gen *generation) nameStreams(entries Registry) {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	for key, id := range entries {
		if _, gone := gen.left[participantOf(key)]; gone {
			logger.Debugf("vkcalls: registry %s -> %d after its hang-up", streamKind(key), id)
			continue
		}
		gen.registry[key] = id
		logger.Debugf("vkcalls: registry %s -> %d", streamKind(key), id)
	}
}

// removeStream drops a hung-up participant's streams from the subscription
// and returns the command that stops them, its number and its entries: by
// compact id where the registry has one, and by its key for a camera asked for
// and not named yet. One fewer is inside from here on, so the answers to this
// command and to the ones before it are not held against the count any more.
func (gen *generation) removeStream(participant string) (int, []LayoutEntry) {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	sequence := gen.takeSeq()
	gen.stoppedAt = gen.commandSeq
	camera := cameraKey(participant)
	_, named := gen.registry[camera]
	asked := gen.participants[participant] && !named
	delete(gen.participants, participant)
	gen.remember(participant)
	var stops []LayoutEntry
	for _, key := range gen.registry.sortedStreams() {
		if participantOf(key) != participant {
			continue
		}
		stops = append(stops, LayoutEntry{Key: key, Compact: gen.registry[key], ByCompact: true, Stop: true})
		delete(gen.registry, key)
	}
	if asked {
		stops = append(stops, LayoutEntry{Key: camera, Stop: true})
	}
	return sequence, stops
}

// remember notes a hang-up and forgets the ones that are old; the caller
// holds registryMu.
func (gen *generation) remember(participant string) {
	now := time.Now()
	for id, at := range gen.left {
		if now.Sub(at) > leftMemory {
			delete(gen.left, id)
		}
	}
	if gen.left == nil {
		gen.left = map[string]time.Time{}
	}
	gen.left[participant] = now
}

// participantOf is the numeric id in a stream description: the registry's
// keys are typed with a participant-type prefix ("u" for USER) before the id
// and end with the kind of the stream.
func participantOf(key string) string {
	id, _, _ := strings.Cut(key, ":")
	return strings.TrimPrefix(id, "u")
}

// onCommandReply reads an answer on the producerCommand channel. A refused
// place is one of two things. The conversation can be full, and the one
// refused gets the next place that is given back. Or fewer people are in it
// than there are places: then places are held for nobody, no newcomer will
// ever be heard, and only a new connection brings them back. The link reads
// well all the while, so this is where it is called lost.
//
// An answer given before the last hang-up decides nothing: places have been
// given back since, and giveBack has asked for whoever waits again.
func (s *Session) onCommandReply(gen *generation, data []byte) {
	gen.watch.replied()
	logger.Debugf("vkcalls: command reply %x", data)
	sequence, refused := refusedPlaces(data)
	if refused == 0 {
		return
	}
	inside, current := gen.insideSince(sequence)
	if !current {
		return
	}
	if inside >= consumerPlaces {
		gen.fullOnce.Do(func() {
			logger.Infof("vkcalls: the conversation is full: %d others, a newcomer waits until one leaves", inside)
		})
		return
	}
	if gen.age() < noPlacesAge {
		logger.Debugf("vkcalls: %d places refused with %d others on a new connection", refused, inside)
		return
	}
	gen.lose(reasonNoPlaces)
}

// insideSince is how many others are in the conversation, and whether nobody
// has left since the command of that number was sent.
func (gen *generation) insideSince(sequence int) (int, bool) {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	// The number on the wire is commandSeq's remainder.
	ago := (gen.commandSeq - sequence) % commandSeqMod
	if ago < 0 {
		ago += commandSeqMod
	}
	return len(gen.participants), ago < gen.commandSeq-gen.stoppedAt
}

// up notes that the connection came up.
func (gen *generation) up() {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	gen.since = time.Now()
}

// age is how long this connection has been up.
func (gen *generation) age() time.Duration {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	if gen.since.IsZero() {
		return 0
	}
	return time.Since(gen.since)
}

// refusedPlaces reads a layout's answer, [0, 0, 0, sequence, [bin(key,
// code)…]]: the number of the command it answers and how many streams it
// refuses a place.
func refusedPlaces(reply []byte) (int, int) {
	const layoutHead = 3
	if len(reply) <= layoutHead || !bytes.Equal(reply[:layoutHead], []byte{0, 0, 0}) {
		return 0, 0
	}
	number, pos, err := readRegistryID(reply, layoutHead)
	if err != nil || pos >= len(reply) {
		return 0, 0
	}
	sequence := int(number)
	var entries int
	switch head := reply[pos]; {
	case head&0xF0 == 0x90:
		entries, pos = int(head&0x0F), pos+1
	case head == 0xDC && pos+3 <= len(reply):
		entries, pos = int(binary.BigEndian.Uint16(reply[pos+1:])), pos+3
	default:
		return sequence, 0
	}
	refused := 0
	for range entries {
		if pos+2 > len(reply) || reply[pos] != 0xC4 {
			break
		}
		end := pos + 2 + int(reply[pos+1])
		if end > len(reply) || end == pos+2 {
			break
		}
		if reply[end-1] == noAvailableTracks {
			refused++
		}
		pos = end
	}
	return sequence, refused
}
