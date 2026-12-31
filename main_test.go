package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/broker"
	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

var client string // path of the built test client

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "mrt")
	if err != nil {
		panic(err)
	}
	client = filepath.Join(dir, "testclient.exe")
	if out, err := exec.Command("go", "build", "-o", client, "./testclient").CombinedOutput(); err != nil {
		panic(string(out))
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// check runs the tool on the test client and returns exit code, output and the kinds of findings.
func check(t *testing.T, options, args string) (int, string, []string) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "report.json")
	all := append([]string{"--jobs", "8", "--patience", "1500ms", "--idle", "500ms", "--wait", "3s", "--json", file},
		strings.Fields(options)...)
	all = append(append(all, "--", client), strings.Fields(args)...)
	var out bytes.Buffer
	code := start(all, &out, &out)
	var report struct {
		Cuts []struct{ Findings []finding }
	}
	if data, err := os.ReadFile(file); err == nil {
		if err := json.Unmarshal(data, &report); err != nil {
			t.Fatal(err)
		}
	}
	var kinds []string
	for _, c := range report.Cuts {
		for _, f := range c.Findings {
			if !slices.Contains(kinds, f.Kind) {
				kinds = append(kinds, f.Kind)
			}
		}
	}
	slices.Sort(kinds)
	return code, out.String(), kinds
}

func TestCorrectClient(t *testing.T) {
	for _, tc := range []struct{ name, options, args string }{
		{"publish qos 1", "", "-publish 4 -qos 1"},
		{"publish qos 2", "", "-publish 4 -qos 2"},
		{"publish qos 2, mqtt 5", "", "-publish 4 -qos 2 -mqtt 5"},
		{"publish with changing payload", "", "-publish 3 -qos 2 -random"},
		{"receive qos 1", "--send test/in", "-subscribe test/in -qos 1"},
		{"receive qos 2", "--send test/in", "-subscribe test/# -qos 2 -expect 3"},
		{"receive qos 2, mqtt 5", "--send test/in", "-subscribe test/+ -qos 2 -expect 3 -mqtt 5"},
		{"both ways", "--send test/in", "-publish 2 -subscribe test/in -qos 2 -expect 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if code, out, _ := check(t, tc.options, tc.args); code != 0 {
				t.Errorf("exit code %d\n%s", code, out)
			}
		})
	}
}

func TestMistakesAreFound(t *testing.T) {
	for _, tc := range []struct {
		fault, options, args string
		kinds                string
		text                 string
	}{
		{"forget", "", "-publish 3 -qos 1", "LOST", "did not send the message again"},
		{"forget", "", "-publish 3 -qos 2 -random", "LOST", "did not send the message again"},
		{"no-dup", "", "-publish 3 -qos 1", "RULE", "without the DUP flag"},
		{"reverse", "", "-publish 3 -qos 1", "RULE", "in a different order"},
		{"new-id", "", "-publish 3 -qos 2", "TWICE", "as a new message"},
		{"new-id", "", "-publish 3 -qos 2 -random -mqtt 5", "TWICE", "reached the broker 2 times"},
		{"drop-queue", "", "-publish 5 -qos 1", "LOST", "never sent it after the reconnect"},
		{"clean-start", "", "-publish 2 -qos 2 -mqtt 5", "TWICE", "with a clean session"},
		{"publish-again", "", "-publish 3 -qos 2", "RULE TWICE", "again after its PUBREL"},
		{"no-reconnect", "", "-publish 3 -qos 1", "LOST OFFLINE", "did not connect again"},
		{"no-reconnect", "--send test/in", "-subscribe test/in -qos 1", "LOST OFFLINE", "exit code 1"},
		{"no-resubscribe", "--send test/in", "-subscribe test/in -qos 1", "LOST", "did not subscribe again"},
		{"trust-session", "--send test/in", "-subscribe test/in -qos 1", "LOST", "SUBSCRIBE 1 was lost"},
		{"ignore-dup", "--send test/in", "-subscribe test/in -qos 1", "LOST", "confirmed it to the broker"},
		{"show-twice", "--send test/in", "-subscribe test/in -qos 2", "TWICE", "was shown 2 times"},
		{"lose-on-reconnect", "--send test/in", "-subscribe test/in -qos 2", "LOST", "confirmed it to the broker"},
		{"count-dup", "--send test/in", "-subscribe test/in -qos 1 -expect 3", "LOST", "ended before this message"},
		{"no-pubcomp", "--send test/in", "-subscribe test/in -qos 2", "LOST STUCK", "never answered PUBREL"},
	} {
		t.Run(tc.fault+" "+tc.args, func(t *testing.T) {
			t.Parallel()
			code, out, kinds := check(t, tc.options, tc.args+" -fault "+tc.fault)
			if code != 1 || strings.Join(kinds, " ") != tc.kinds || !strings.Contains(out, tc.text) {
				t.Errorf("exit code %d, found %v, want %s with %q\n%s", code, kinds, tc.kinds, tc.text, out)
			}
		})
	}
}

func TestCleanSession(t *testing.T) {
	code, out, kinds := check(t, "--send test/in", "-subscribe test/in -qos 1 -clean")
	if code != 1 || strings.Join(kinds, " ") != "LOST" || !strings.Contains(out, "clean session, so messages on their way were forgotten") {
		t.Errorf("exit code %d, found %v\n%s", code, kinds, out)
	}
}

func TestCleanSessionDoublesQoS2(t *testing.T) {
	code, out, kinds := check(t, "", "-publish 2 -qos 2 -clean")
	if code != 1 || strings.Join(kinds, " ") != "TWICE" || !strings.Contains(out, "could not see that it is the same message") {
		t.Errorf("exit code %d, found %v\n%s", code, kinds, out)
	}
}

func TestQoS0Receiver(t *testing.T) {
	if code, out, _ := check(t, "--send test/in", "-subscribe test/in -qos 0 -clean"); code != 0 {
		t.Errorf("exit code %d\n%s", code, out)
	}
	code, out, _ := check(t, "--send test/in", "-subscribe test/in -qos 0 -clean -fault no-resubscribe")
	if code != 1 || !strings.Contains(out, "did not subscribe again") {
		t.Errorf("exit code %d\n%s", code, out)
	}
}

func TestCannotRun(t *testing.T) {
	for _, tc := range []struct{ name, options, args, text string }{
		{"no connection", "", "-h", "did not connect"},
		{"no subscription", "--send test/in", "-publish 1", "did not subscribe"},
		{"other topic", "--send other", "-subscribe test/in", "did not subscribe"},
		{"not printed", "--send test/in --seen shown:{n}", "-subscribe test/in", `did not print "shown:10001"`},
		{"only qos 0", "", "-publish 2 -qos 0", "nothing to test"},
		{"wildcard", "--send test/#", "", "without + and #"},
		{"no number", "--send test/in=hello", "", "need {n}"},
		{"port and jobs", "--port 18830", "", "--jobs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, out, _ := check(t, tc.options, tc.args)
			if code != 2 || !strings.Contains(out, tc.text) {
				t.Errorf("exit code %d\n%s", code, out)
			}
		})
	}
	var out bytes.Buffer
	if code := start(nil, &out, &out); code != 2 || !strings.Contains(out.String(), "Usage:") {
		t.Errorf("no command: exit code %d", code)
	}
	if code := start([]string{"--", "/no/such/program"}, &out, &out); code != 2 {
		t.Errorf("missing program: exit code %d", code)
	}
}

func TestPicture(t *testing.T) {
	file := filepath.Join(t.TempDir(), "problem.svg")
	check(t, "--svg "+file, "-publish 1 -qos 2 -fault new-id")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := xml.Unmarshal(data, new(struct{})); err != nil {
		t.Error(err)
	}
	if !strings.Contains(string(data), "connection cut") {
		t.Error("the cut is not in the picture")
	}
}

func TestShown(t *testing.T) {
	c := &config{send: &broker.Message{Topic: "a"}, count: 2, seen: `{"id": {n}}`}
	if got := c.shown(`{"id": 10001} {"id": 10001} {"id": 100021}`); !slices.Equal(got, []int{2, 0}) {
		t.Errorf("got %v", got)
	}
	c.seen = "v={n}"
	if got := c.shown("v=10001\nv=100020 v=10002"); !slices.Equal(got, []int{1, 1}) {
		t.Errorf("got %v", got)
	}
}

func TestSpread(t *testing.T) {
	cuts := make([]broker.Cut, 100)
	for i := range cuts {
		cuts[i].Nth = i
	}
	got := spread(cuts, 10)
	if len(got) != 10 || got[0].Nth != 0 || got[9].Nth != 99 {
		t.Errorf("got %v", got)
	}
	if len(spread(cuts, 0)) != 100 || len(spread(cuts, 1)) != 1 {
		t.Error("limits 0 and 1")
	}
}

func TestEveryCutHasWords(t *testing.T) {
	seen := map[string]bool{}
	for _, typ := range []packet.Type{packet.Publish, packet.Puback, packet.Pubrec, packet.Pubrel, packet.Pubcomp, packet.Subscribe} {
		for _, lost := range []bool{true, false} {
			seen[describe(broker.Cut{Type: typ, Nth: 1, Lost: lost})] = true
		}
	}
	if len(seen) != 12 {
		t.Errorf("two cuts have the same text: %v", seen)
	}
}
