package bitrix24

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// started is a provider of a process that has just started, with its guests in path.
func (f *fake) started(path string) *Provider {
	p := f.provider()
	p.store.path = path
	return p
}

func sentHash(t *testing.T, f *fake, call int) string {
	t.Helper()
	regs := f.requests(stepReg)
	if call >= len(regs) {
		t.Fatalf("%d registers, want more than %d", len(regs), call)
	}
	_, rest, _ := strings.Cut(regs[call].body, "&user_hash=")
	hash, _, _ := strings.Cut(rest, "&")
	return hash
}

func guestsIn(t *testing.T, path string) map[string]storedGuest {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got guestFile
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	return got.Guests
}

func TestAGuestComesBackAfterARestart(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	path := filepath.Join(t.TempDir(), "guests.json")
	mustIssue(t, f.started(path))
	mustIssue(t, f.started(path))
	if got := []string{sentHash(t, f, 0), sentHash(t, f, 1)}; got[0] != "" || got[1] != fakeHash {
		t.Fatalf("hashes sent %q, want none and then the kept one", got)
	}
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), fakePortal) || strings.Contains(string(raw), fakeAlias) {
		t.Fatalf("the file names the room, or %v", err)
	}
	if info, err := os.Stat(path); err != nil || runtime.GOOS != windowsOS && info.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v, %v", info.Mode(), err)
	}
}

func TestWithoutAFileAGuestIsMadeAnew(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	mustIssue(t, f.provider())
	mustIssue(t, f.provider())
	if got := sentHash(t, f, 1); got != "" {
		t.Fatalf("sent %q", got)
	}
}

func TestARefusedGuestIsForgottenAndMadeAnew(t *testing.T) {
	t.Parallel()
	for name, refusal := range map[string]fakeAnswer{
		"a status": {status: http.StatusForbidden},
		"no guest": {body: `{"error":"USER_REGISTER_ERROR"}`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFake(t, nil)
			path := filepath.Join(t.TempDir(), "guests.json")
			p := f.started(path)
			p.store.put(guestStoreKey(fakeRoomID, 0), "stale0000", time.Now())
			f.queue(stepReg, refusal, goodAnswers()[stepReg])
			mustIssue(t, p)
			if got := []string{sentHash(t, f, 0), sentHash(t, f, 1)}; got[0] != "stale0000" || got[1] != "" {
				t.Fatalf("hashes sent %q", got)
			}
			if got := guestsIn(t, path)[guestStoreKey(fakeRoomID, 0)].Value; got != fakeHash {
				t.Fatalf("kept %q", got)
			}
		})
	}
}

func TestAnOutageForgetsNoGuest(t *testing.T) {
	t.Parallel()
	f := newFake(t, map[string]fakeAnswer{stepReg: {status: http.StatusBadGateway}})
	path := filepath.Join(t.TempDir(), "guests.json")
	p := f.started(path)
	p.store.put(guestStoreKey(fakeRoomID, 0), "kept0000", time.Now())
	if _, err := issue(t, p, fakeRoomID); err == nil {
		t.Fatal("joined")
	}
	if got := guestsIn(t, path)[guestStoreKey(fakeRoomID, 0)].Value; got != "kept0000" {
		t.Fatalf("kept %q", got)
	}
}

func TestTwoLinksOfOneProcessShareNoGuest(t *testing.T) {
	t.Parallel()
	p := New()
	seen := map[string]bool{}
	for i := range guestSlots {
		seen[p.slotKey(guestKey{room: fakeRoomID, name: strconv.Itoa(i)})] = true
	}
	if len(seen) != guestSlots || seen[""] {
		t.Fatalf("places %v", seen)
	}
	if got := p.slotKey(guestKey{room: fakeRoomID, name: "one more"}); got != "" {
		t.Fatalf("a link past the last place got %q", got)
	}
	if first := p.slotKey(guestKey{room: fakeRoomID, name: "0"}); first != guestStoreKey(fakeRoomID, 0) {
		t.Fatalf("a rejoin got %q", first)
	}
	if other := p.slotKey(guestKey{room: "other.bitrix24.ru/x", name: "0"}); other != guestStoreKey("other.bitrix24.ru/x", 0) {
		t.Fatalf("another room got %q", other)
	}
}

// The Rust client keeps its guests in the same file.
func TestTheGuestFilesKey(t *testing.T) {
	t.Parallel()
	const want = "8d9628f085352cb24fa5557ff41862fee3b472e1dd24797a5646981242ead844"
	if got := guestStoreKey("acme.bitrix24.ru/abcd1234", 0); got != want {
		t.Fatalf("key %s", got)
	}
}

func TestTheGuestFileIsBoundedAndSurvivesRubbish(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "guests.json")
	now := time.Unix(1_800_000_000, 0)
	for _, rubbish := range []string{"not json", `{"v":2,"guests":{"k":{"value":"x"}}}`, strings.Repeat(" ", maxGuestFile+1)} {
		if err := os.WriteFile(path, []byte(rubbish), 0o600); err != nil {
			t.Fatal(err)
		}
		s := guestStore{path: path}
		if got := s.get("k", now); got != "" {
			t.Fatalf("read %q out of rubbish", got)
		}
		s.put("k", "fresh", now)
		if got := s.get("k", now); got != "fresh" {
			t.Fatalf("read %q", got)
		}
	}
	// Two processes write in turn; neither loses the other's guest.
	a, b := guestStore{path: path}, guestStore{path: path}
	a.put("a", "1", now)
	b.put("b", "2", now)
	if a.get("b", now) != "2" || b.get("a", now) != "1" {
		t.Fatal("a guest of the other process is lost")
	}
	a.put("long", strings.Repeat("x", maxGuestValue+1), now)
	for i := range maxGuests {
		a.put("n"+strconv.Itoa(i), "v", now.Add(time.Duration(i+1)*time.Second))
	}
	all := guestsIn(t, path)
	if len(all) != maxGuests || all["k"].Value != "" || all["long"].Value != "" || all["n0"].Value != "v" {
		t.Fatalf("%d guests, k %q", len(all), all["k"].Value)
	}
	// A guest in use is not the oldest; its time is written once a day.
	later := now.Add(48 * time.Hour)
	if a.get("n0", later) != "v" || guestsIn(t, path)["n0"].Used != later.Unix() {
		t.Fatal("the use of a guest is not written")
	}
}

func TestAFileThatCannotBeWrittenStopsNoJoin(t *testing.T) {
	t.Parallel()
	f := newFake(t, nil)
	mustIssue(t, f.started(filepath.Join(t.TempDir(), "missing", "guests.json")))
}
