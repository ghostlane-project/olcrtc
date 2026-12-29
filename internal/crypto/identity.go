package crypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ErrIdentity is returned for a server identity seed or a server public key
// that is not 64 hex characters.
var ErrIdentity = errors.New("not 64 hex characters")

// ParseIdentity reads a server identity from its seed, 64 hex characters. The
// error never quotes the value.
func ParseIdentity(seedHex string) (ed25519.PrivateKey, error) {
	seed, err := decode32(seedHex)
	if err != nil {
		return nil, fmt.Errorf("server identity: %w", err)
	}
	defer clear(seed)
	return ed25519.NewKeyFromSeed(seed), nil
}

// ParseServerKey reads a server's public key, 64 hex characters.
func ParseServerKey(keyHex string) (ed25519.PublicKey, error) {
	key, err := decode32(keyHex)
	if err != nil {
		return nil, fmt.Errorf("server key: %w", err)
	}
	return ed25519.PublicKey(key), nil
}

// PublicHex is the public half of identity as a link carries it.
func PublicHex(identity ed25519.PrivateKey) string {
	public, ok := identity.Public().(ed25519.PublicKey)
	if !ok {
		return ""
	}
	return hex.EncodeToString(public)
}

func decode32(text string) ([]byte, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(text))
	if err != nil || len(raw) != ed25519.SeedSize {
		return nil, ErrIdentity
	}
	return raw, nil
}

// LoadIdentityFile reads the identity kept at path, and on the first start,
// when there is no file, draws one and writes its seed there, readable by the
// owner alone. A file that is there is never replaced: one that cannot be
// read, or holds anything else, is an error, since a server that quietly drew
// another identity would be refused by every link that carries the old one.
func LoadIdentityFile(path string) (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- an explicit path in the user's config file
	if errors.Is(err, fs.ErrNotExist) {
		if createErr := createIdentityFile(path); createErr != nil {
			return nil, createErr
		}
		data, err = os.ReadFile(path) // #nosec G304 -- as above
	}
	if err != nil {
		return nil, fmt.Errorf("read identity file: %w", err)
	}
	identity, err := ParseIdentity(string(data))
	if err != nil {
		return nil, fmt.Errorf("identity file %s: %w", path, err)
	}
	return identity, nil
}

// createIdentityFile writes a new seed to path. It is written whole to a file
// beside it first and then linked into place, so that two processes starting
// at once end with one identity and neither ever reads half of it.
func createIdentityFile(path string) error {
	var seed [ed25519.SeedSize]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return fmt.Errorf("draw identity: %w", err)
	}
	defer clear(seed[:])
	tmp, err := os.CreateTemp(filepath.Dir(path), ".identity-*") // mode 0600
	if err != nil {
		return fmt.Errorf("create identity file: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, writeErr := tmp.WriteString(hex.EncodeToString(seed[:]) + "\n")
	if err := errors.Join(writeErr, tmp.Sync(), tmp.Close()); err != nil {
		return fmt.Errorf("write identity file: %w", err)
	}
	if linkErr := os.Link(tmp.Name(), path); linkErr != nil && !errors.Is(linkErr, fs.ErrExist) {
		return fmt.Errorf("create identity file: %w", linkErr)
	}
	return nil
}
