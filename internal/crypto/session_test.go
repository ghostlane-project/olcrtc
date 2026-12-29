package crypto

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRenewDrawsNewPrefixesAndKeepsTheWindows(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	client, err := NewKeySet(key, Client)
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewKeySet(key, Server)
	if err != nil {
		t.Fatal(err)
	}
	prefix := func() ([]byte, []byte) {
		record, err := client.Seal([]byte("x"), []byte("lane"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := server.Open(record, []byte("lane")); err != nil {
			t.Fatal(err)
		}
		return record[len(recordMagic)+8 : recordHeaderSize], record
	}
	first, old := prefix()
	client.Renew()
	second, _ := prefix()
	if bytes.Equal(first, second) {
		t.Fatal("two joins carry one prefix")
	}
	if _, err := server.Open(old, []byte("lane")); !errors.Is(err, ErrReplayDuplicate) {
		t.Fatalf("a replay of the first join = %v", err)
	}
}

func TestASessionSetDerivesNoSessionOfItsOwn(t *testing.T) {
	room, err := NewKeySet(bytes.Repeat([]byte{1}, 32), Client)
	if err != nil {
		t.Fatal(err)
	}
	session, err := room.Session(make([]byte, 32), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Session(make([]byte, 32), make([]byte, 32)); !errors.Is(err, ErrNotARoomKeySet) {
		t.Fatalf("Session of a session = %v", err)
	}
}

func TestTheIdentityFileIsWrittenOnceForItsOwnerAlone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity")
	first, err := LoadIdentityFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("mode %v", info.Mode())
	}
	second, err := LoadIdentityFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if PublicHex(first) != PublicHex(second) || len(PublicHex(first)) != 64 {
		t.Fatal("the identity changed between starts")
	}
	if err := os.WriteFile(path, []byte("not a seed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadIdentityFile(path); !errors.Is(err, ErrIdentity) {
		t.Fatalf("a broken file = %v", err)
	}
}
