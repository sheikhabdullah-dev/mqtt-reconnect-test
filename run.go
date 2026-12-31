package main

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/broker"
)

// config holds the settings of a test.
type config struct {
	command  []string
	send     *broker.Message // with {n} in the payload
	count    int
	seen     string // what the program prints for a message, with {n}
	port     int
	limit    time.Duration // longest normal run
	idle     time.Duration // a run without packets for this long is over
	wait     time.Duration // time to connect again
	patience time.Duration // time to put right what is missing
	jobs     int
	maxCuts  int
}

// first is the number of the first test message. Five digits are rarely in other output.
const first = 10001

func (c *config) messages() []broker.Message {
	if c.send == nil {
		return nil
	}
	list := make([]broker.Message, c.count)
	for i := range list {
		list[i] = *c.send
		list[i].Payload = strings.ReplaceAll(c.send.Payload, "{n}", strconv.Itoa(first+i))
	}
	return list
}

// shown counts how often the program printed each test message.
func (c *config) shown(output string) []int {
	if c.send == nil {
		return nil
	}
	counts := make([]int, c.count)
	for i := range counts {
		text := strings.ReplaceAll(c.seen, "{n}", strconv.Itoa(first+i))
		pattern := regexp.QuoteMeta(text)
		if d := text[len(text)-1]; d >= '0' && d <= '9' {
			pattern += `(?:\D|$)`
		}
		counts[i] = len(regexp.MustCompile(pattern).FindAllStringIndex(output, -1))
	}
	return counts
}

// outcome is one run of the program.
type outcome struct {
	broker.Result
	Shown       []int
	Output      string
	Exited      bool // the program ended by itself
	ExitCode    int
	Reconnected bool
	Took        time.Duration
}

// output collects what the program prints.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

// run starts the program once. ready tells when a run with a cut has nothing left to wait for.
func (c *config) run(cut *broker.Cut, ready func(accepted, seen []broker.Message) bool) (*outcome, error) {
	b, err := broker.Listen(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.port)), c.messages(), cut)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	port := strconv.Itoa(b.Port())
	args := make([]string, len(c.command))
	for i, a := range c.command {
		args[i] = strings.NewReplacer("{host}", "127.0.0.1", "{port}", port).Replace(a)
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Env = append(os.Environ(), "MQTT_HOST=127.0.0.1", "MQTT_PORT="+port,
		"MQTT_URL=mqtt://127.0.0.1:"+port, "PYTHONUNBUFFERED=1")
	out := &output{}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.WaitDelay = time.Second
	ownGroup(cmd)
	if err := cmd.Start(); err != nil {
		b.Close()
		return nil, err
	}
	exited := make(chan struct{})
	go func() {
		cmd.Wait()
		close(exited)
	}()

	o := &outcome{}
	for tick := time.NewTicker(20 * time.Millisecond); ; {
		select {
		case <-exited:
			o.Exited = true
		case <-tick.C:
		}
		if o.Exited {
			tick.Stop()
			time.Sleep(50 * time.Millisecond) // let the broker read what is still on its way
			break
		}
		if c.over(cut, b.Status(), time.Since(start), func() bool {
			accepted, seen := b.Snapshot()
			return ready(accepted, seen) && c.allShown(out.String())
		}) {
			tick.Stop()
			break
		}
	}
	o.Result = b.Close()
	if !o.Exited {
		interrupt(cmd)
		select {
		case <-exited:
		case <-time.After(2 * time.Second):
		}
	}
	kill(cmd) // also programs that it started and left behind
	<-exited
	o.ExitCode = cmd.ProcessState.ExitCode()
	o.Output = out.String()
	o.Shown = c.shown(o.Output)
	o.Reconnected = o.Reconnects > 0
	o.Took = time.Since(start)
	return o, nil
}

func (c *config) allShown(output string) bool {
	for _, n := range c.shown(output) {
		if n == 0 {
			return false
		}
	}
	return true
}

// over decides whether a run has come to its end.
func (c *config) over(cut *broker.Cut, s broker.Status, age time.Duration, ready func() bool) bool {
	if cut == nil {
		if !s.Connected {
			return age > c.wait
		}
		return age > c.limit+c.patience || (age > c.limit && !s.Open) ||
			(s.Quiet > c.idle && !s.Open && s.SendDone) || s.Quiet > c.patience
	}
	if s.CutAt.IsZero() { // the point of the cut did not come yet
		return age > c.limit+c.patience || s.Quiet > c.patience
	}
	since := time.Since(s.CutAt)
	if s.Reconnects == 0 {
		return since > c.wait
	}
	if since > c.wait+c.limit+c.patience {
		return true
	}
	if !s.Open && s.SendDone && ready() {
		return s.Quiet > 700*time.Millisecond || since > c.limit
	}
	return s.Quiet > c.patience
}

var errNoConnection = errors.New("the program did not connect to the broker. It gets the address in MQTT_HOST and MQTT_PORT, or in {host} and {port} in the command")

// normal runs the program without a cut and checks that there is something to test.
func (c *config) normal() (*outcome, error) {
	o, err := c.run(nil, nil)
	if err != nil {
		return nil, err
	}
	fail := func(err error) error {
		if text := strings.TrimSpace(o.Output); text != "" {
			lines := strings.Split(text, "\n")
			return fmt.Errorf("%w\nThe program printed:\n  %s", err, strings.Join(lines[max(0, len(lines)-8):], "\n  "))
		}
		return err
	}
	if len(o.Connections) == 0 {
		return nil, fail(errNoConnection)
	}
	if o.Exited && o.ExitCode != 0 {
		return nil, fail(fmt.Errorf("the program failed with exit code %d before any cut", o.ExitCode))
	}
	if c.send != nil {
		if !o.Subscribed {
			return nil, fail(fmt.Errorf("the program did not subscribe to a topic that covers %q", c.send.Topic))
		}
		for i, n := range o.Shown {
			if n == 0 {
				return nil, fail(fmt.Errorf("the program did not print %q. Print each message, or use --seen to say what it prints",
					strings.ReplaceAll(c.seen, "{n}", strconv.Itoa(first+i))))
			}
		}
	}
	return o, nil
}
