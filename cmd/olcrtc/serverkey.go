package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/openlibrecommunity/olcrtc/internal/app/session"
	"github.com/openlibrecommunity/olcrtc/internal/crypto"
)

// errNoIdentity is -server-key on a config that names no identity.
var errNoIdentity = errors.New("no crypto.identity or crypto.identity_file in the config")

// isServerKeyFlag reports whether the argument asks for the server's key.
func isServerKeyFlag(arg string) bool {
	return arg == "-server-key" || arg == "--server-key"
}

// writeServerKey writes the public half of the identity of the server the
// config at path describes, 64 hex digits and nothing else: what a client's
// link carries as server-key. An identity file that does not exist yet is
// written, so the key can be handed out before the first start. Failover
// profiles that name identities of their own get a line each, with the name.
func writeServerKey(w io.Writer, path string) error {
	cfg, err := loadConfig(path)
	if err != nil {
		return err
	}
	configs := []session.Config{cfg.scfg}
	names := []string{""}
	for _, profile := range cfg.profiles {
		if profile.Config.IdentityHex == cfg.scfg.IdentityHex && profile.Config.IdentityFile == cfg.scfg.IdentityFile {
			continue
		}
		configs, names = append(configs, profile.Config), append(names, profile.Name+" ")
	}
	written := false
	for i, scfg := range configs {
		identity, err := session.ServerIdentity(scfg)
		if err != nil {
			return fmt.Errorf("server key: %w", err)
		}
		if identity == nil {
			continue
		}
		if _, err := fmt.Fprintf(w, "%s%s\n", names[i], crypto.PublicHex(identity)); err != nil {
			return fmt.Errorf("print server key: %w", err)
		}
		written = true
	}
	if !written {
		return errNoIdentity
	}
	return nil
}
