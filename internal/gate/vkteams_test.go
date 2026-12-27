package gate

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// ai-generated: whole file, the vkteams leg of the gate: its plan and its pool.

// A made-up join link: the hash is the last path segment.
const fakeVkTeams = "https://calls.myteam.mail.ru/join/abcDEF123-made-up-hash"

func TestVkTeamsIsALoadPairInTheDefaultWalk(t *testing.T) {
	if !slices.Contains(localProviders(), "vkteams") {
		t.Fatalf("default walk %v lacks vkteams", localProviders())
	}
	lt, err := NewLocalTarget(LocalOptions{
		WorkDir: t.TempDir(), Providers: []string{"vkteams"}, Transports: []string{"vp8channel", "videochannel"},
		VkTeamsRooms: []string{fakeVkTeams},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := make([]string, 0, 10)
	for _, transport := range []string{"vp8channel", "videochannel"} {
		want = append(want, "vkteams/"+transport+"/cli/S0", "vkteams/"+transport+"/mobile/S0")
	}
	for _, id := range []string{"S1", "S2", "S3", "S4", "S5", "S7"} {
		want = append(want, "vkteams/vp8channel/mobile/"+id)
	}
	got := planned(lt, "cli", "mobile")
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("plan:\n%q\nwant\n%q", got, want)
	}
}

func TestVkTeamsRoomIsThePoolsJoinLink(t *testing.T) {
	second := "https://calls.myteam.mail.ru/join/second-made-up-hash"
	lt, err := NewLocalTarget(LocalOptions{
		WorkDir: t.TempDir(), Providers: []string{"vkteams"}, Transports: []string{"vp8channel"},
		VkTeamsRooms: []string{fakeVkTeams, second}, RunNumber: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	r, err := lt.room(context.Background(), "vkteams")
	if err != nil || r != second {
		t.Fatalf("vkteams room = %q %v, want the pool entry of the run, as given", r, err)
	}
	lt.opts.VkTeamsRooms = nil
	_, err = lt.room(context.Background(), "vkteams")
	if !errors.Is(err, ErrPoolRoom) || !strings.HasPrefix(err.Error(), "vkteams:") {
		t.Fatalf("an empty pool: err = %v, want %v under the provider's name", err, ErrPoolRoom)
	}
}

func TestEndpointSecretsWithholdTheVkTeamsHash(t *testing.T) {
	ep := Endpoint{Provider: "vkteams", Transport: "vp8channel", Room: fakeVkTeams, Key: "k"}
	got := ep.Secrets()
	for _, want := range []string{fakeVkTeams, "abcDEF123-made-up-hash", "k"} {
		if !slices.Contains(got, want) {
			t.Errorf("Secrets = %v, lacks %q", got, want)
		}
	}
}

func TestCIHandsAndRequiresTheVkTeamsPool(t *testing.T) {
	ci := ciWorkflow(t)
	if n := strings.Count(ci, "OLCRTC_GATE_VKTEAMS_ROOMS: ${{ secrets.GATE_VKTEAMS_ROOMS }}"); n != 3 {
		t.Errorf("ci.yml hands the vkteams pool to %d gate steps, want 3", n)
	}
	if !strings.Contains(ci, "require GATE_VKTEAMS_ROOMS ") {
		t.Error("ci.yml does not require GATE_VKTEAMS_ROOMS, and its leg is in the matrix")
	}
}

// The mask step is run for real, the other pools unset.
func TestTheVkTeamsMaskBlockMasksTheLinkAndItsHash(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash on the PATH")
	}
	cmd := exec.Command(bash, "-c", maskStep(t))
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GATE_VKTEAMS_ROOMS=" + fakeVkTeams + ", " + fakeVkTeams + "?x=1"}
	out, _ := cmd.Output()
	want := []string{fakeVkTeams, fakeVkTeams + "?x=1", "abcDEF123-made-up-hash"}
	slices.Sort(want)
	if got := maskedBy(string(out)); !slices.Equal(got, want) {
		t.Errorf("the block masks %q, want %q", got, want)
	}
}

// maskStep is the script of the CI's step that masks the secrets.
func maskStep(t *testing.T) string {
	t.Helper()
	var wf struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(ciWorkflow(t)), &wf); err != nil {
		t.Fatal(err)
	}
	for _, st := range wf.Jobs["gate-local"].Steps {
		if st.Name == "Mask and require the secrets" {
			return st.Run
		}
	}
	t.Fatal("ci.yml has no step that masks the secrets")
	return ""
}

// maskedBy is every value the step's output masks, sorted, each once.
func maskedBy(out string) []string {
	var got []string
	for line := range strings.SplitSeq(out, "\n") {
		if v, ok := strings.CutPrefix(line, "::add-mask::"); ok {
			got = append(got, v)
		}
	}
	slices.Sort(got)
	return slices.Compact(got)
}
