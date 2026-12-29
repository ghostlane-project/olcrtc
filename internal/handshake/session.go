package handshake

// A session's own keys, and a server that proves itself. The hello may carry
// a fresh X25519 public key, the welcome that answers it another, and both
// ends derive the session's keys from the secret the two agree on together
// with the room key (crypto.KeySet.Session). A server with an identity signs
// the transcript of the exchange, and a client that knows the public half
// accepts no other welcome. Every field is additive: an end that does not
// know it ignores it, and the session stays under the room key.

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// transcriptPrefix opens the bytes the server's identity signs, and
	// whose digest salts the session's keys.
	transcriptPrefix = "olcrtc v3 welcome\n"
	shareSize        = 32
)

var (
	// ErrServerUnproven is returned to a client that knows its server's
	// public key when no welcome proved the holder of it.
	ErrServerUnproven = errors.New("the server did not prove itself")
	// ErrKeyShare is returned for a key share that is no X25519 public key,
	// or one the two ends would agree on an all-zero secret with.
	ErrKeyShare = errors.New("invalid key share")
)

// Share is what a session's keys are derived from: the X25519 secret and the
// digest of the transcript. crypto.KeySet.Session takes both.
type Share struct {
	Shared []byte
	Salt   []byte
}

// Wipe clears the secret once the keys are derived.
func (s *Share) Wipe() { clear(s.Shared) }

// Offer is what a client says in its hello and asks of the welcome.
type Offer struct {
	DeviceID string
	Claims   map[string]any
	// ServerKey is the server's public identity, when the client knows it.
	ServerKey ed25519.PublicKey

	challenge string
	private   *ecdh.PrivateKey // the hello's own, dropped with the offer
}

// Answer is what a welcome gave the client.
type Answer struct {
	SessionID string
	PeerID    string
	// Share is nil when the server offered no key share: the session stays
	// under the room key.
	Share *Share
}

// Terms is what a server answers a hello with.
type Terms struct {
	PeerID string
	// Identity signs the transcript; nil for a server without one.
	Identity ed25519.PrivateKey
	// Agree takes the session's share before the welcome is written, and
	// reports whether the server holds its keys ready. Nil, or false, and
	// the welcome offers none.
	Agree func(*Share) bool
}

func newShare() (*ecdh.PrivateKey, error) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate key share: %w", err)
	}
	return key, nil
}

// parseShare reads a peer's public key and agrees on the secret with it.
// ecdh refuses an all-zero secret.
func parseShare(private *ecdh.PrivateKey, peerHex string) ([]byte, []byte, error) {
	peer, err := hex.DecodeString(peerHex)
	if err != nil || len(peer) != shareSize {
		return nil, nil, ErrKeyShare
	}
	public, err := ecdh.X25519().NewPublicKey(peer)
	if err != nil {
		return nil, nil, ErrKeyShare
	}
	shared, err := private.ECDH(public)
	if err != nil {
		return nil, nil, ErrKeyShare
	}
	return shared, peer, nil
}

// transcript is the prefix, then each part as its length, four bytes big
// endian, and its bytes: the challenge, the client's share, the server's
// share, the session ID, the peer ID and the device ID.
func transcript(challenge, clientShare, serverShare []byte, sessionID, peerID, deviceID string) []byte {
	out := []byte(transcriptPrefix)
	for _, part := range [][]byte{
		challenge, clientShare, serverShare, []byte(sessionID), []byte(peerID), []byte(deviceID),
	} {
		out = binary.BigEndian.AppendUint32(out, uint32(len(part))) //nolint:gosec // bounded by MaxMessageSize
		out = append(out, part...)
	}
	return out
}

// share checks the welcome's key share and, for a pinned server, its proof.
// An error means the welcome is not one to take.
func (o *Offer) share(w *Welcome) (*Share, error) {
	if o.private == nil {
		return nil, nil //nolint:nilnil // no share was sent, so none is read
	}
	unproven := func(err error) error {
		if o.ServerKey == nil {
			return err
		}
		return fmt.Errorf("%w: %w", ErrServerUnproven, err)
	}
	if w.Eph == "" {
		if o.ServerKey == nil {
			return nil, nil //nolint:nilnil // a server of an earlier release
		}
		return nil, fmt.Errorf("%w: its welcome carries no proof", ErrServerUnproven)
	}
	shared, serverShare, err := parseShare(o.private, w.Eph)
	if err != nil {
		return nil, unproven(err)
	}
	challenge, err := hex.DecodeString(o.challenge)
	if err != nil {
		return nil, fmt.Errorf("challenge: %w", err)
	}
	signed := transcript(challenge, o.private.PublicKey().Bytes(), serverShare, w.SessionID, w.PeerID, o.DeviceID)
	if o.ServerKey != nil {
		proof, err := hex.DecodeString(w.Proof)
		if err != nil || len(o.ServerKey) != ed25519.PublicKeySize || !ed25519.Verify(o.ServerKey, signed, proof) {
			clear(shared)
			return nil, fmt.Errorf("%w: its proof does not verify", ErrServerUnproven)
		}
	}
	salt := sha256.Sum256(signed)
	return &Share{Shared: shared, Salt: salt[:]}, nil
}

// agree answers the hello's key share, if it has one of the right shape: the
// welcome gets a share of its own, and a proof from a server with an
// identity. A hello with anything else in eph is an earlier release's. An
// error is a share nobody honest sends.
func (t Terms) agree(h *Hello, w *Welcome) error {
	if t.Agree == nil || len(h.Eph) != hex.EncodedLen(shareSize) {
		return nil
	}
	clientShare, err := hex.DecodeString(h.Eph)
	if err != nil {
		return nil //nolint:nilerr // not a key share
	}
	private, err := newShare()
	if err != nil {
		return err
	}
	return t.answerShare(private, h, clientShare, w)
}

func (t Terms) answerShare(private *ecdh.PrivateKey, h *Hello, clientShare []byte, w *Welcome) error {
	shared, _, err := parseShare(private, h.Eph)
	if err != nil {
		return err
	}
	challenge, err := hex.DecodeString(h.Challenge)
	if err != nil {
		clear(shared)
		return ErrChallengeRequired
	}
	serverShare := private.PublicKey().Bytes()
	signed := transcript(challenge, clientShare, serverShare, w.SessionID, w.PeerID, h.DeviceID)
	salt := sha256.Sum256(signed)
	share := &Share{Shared: shared, Salt: salt[:]}
	defer share.Wipe()
	if !t.Agree(share) {
		return nil
	}
	w.Eph = hex.EncodeToString(serverShare)
	if t.Identity != nil {
		w.Proof = hex.EncodeToString(ed25519.Sign(t.Identity, signed))
	}
	return nil
}
