// Command mqtt-reconnect-test finds MQTT messages that are lost or doubled when the connection breaks.
//
// It runs a program against its own broker, once without trouble and then once for each
// packet that matters, with the connection cut at exactly that packet.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/broker"
)

const usage = `Usage: mqtt-reconnect-test [options] -- <command that starts your MQTT program>

The program gets the address of the test broker in MQTT_HOST, MQTT_PORT and MQTT_URL,
or in place of {host} and {port} in the command.

Exit code: 0 all messages arrived, 1 something went wrong, 2 the test could not run.

Options:
`

func main() { os.Exit(start(os.Args[1:], os.Stdout, os.Stderr)) }

func start(args []string, stdout, stderr io.Writer) int {
	c := &config{}
	fs := flag.NewFlagSet("mqtt-reconnect-test", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	send := fs.String("send", "", "also test receiving: `topic=payload` to send, with {n} for the number of the message")
	fs.StringVar(&c.seen, "seen", "", "what the program prints for a message, with {n} (default: the payload)")
	fs.IntVar(&c.count, "count", 3, "how many messages to send")
	qos := fs.Int("qos", 2, "QoS of the messages to send. The program can subscribe with a lower one")
	fs.IntVar(&c.port, "port", 0, "port of the test broker, for a program with a fixed port (default: a free one)")
	fs.DurationVar(&c.limit, "time", 10*time.Second, "how long to watch a program that never stops")
	fs.DurationVar(&c.idle, "idle", 2*time.Second, "end the normal run after this long without a packet")
	fs.DurationVar(&c.wait, "wait", 30*time.Second, "how long the program may take to connect again")
	fs.DurationVar(&c.patience, "patience", 8*time.Second, "how long to wait for a message that is still missing")
	fs.IntVar(&c.jobs, "jobs", 1, "runs at the same time. Use it if copies of the program do not disturb each other")
	fs.IntVar(&c.maxCuts, "max-cuts", 60, "test at most this many cuts, evenly spread. 0 tests all")
	trace := fs.Bool("trace", false, "show the packets of the first run with each problem")
	jsonFile := fs.String("json", "", "also write the result to this `file`")
	svgFile := fs.String("svg", "", "draw the first problem in this `file`")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	fail := func(err error) int {
		fmt.Fprintln(stderr, "mqtt-reconnect-test:", err)
		return 2
	}
	c.command = fs.Args()
	if len(c.command) == 0 {
		fs.Usage()
		return 2
	}
	if *send != "" {
		topic, payload, _ := strings.Cut(*send, "=")
		if payload == "" {
			payload = "test {n}"
		}
		if c.seen == "" {
			c.seen = payload
		}
		switch {
		case topic == "" || strings.ContainsAny(topic, "+#"):
			return fail(errors.New("--send needs a topic without + and #"))
		case !strings.Contains(payload, "{n}") || !strings.Contains(c.seen, "{n}"):
			return fail(errors.New("the payload in --send and the text in --seen need {n}, so that messages can be told apart"))
		case *qos < 0 || *qos > 2:
			return fail(errors.New("--qos is 0, 1 or 2"))
		case c.count < 1 || c.count > 1000:
			return fail(errors.New("--count is 1 to 1000"))
		}
		c.send = &broker.Message{Topic: topic, Payload: payload, QoS: byte(*qos)}
	}
	if c.port != 0 && c.jobs > 1 {
		return fail(errors.New("--jobs needs a free port for each run, so it does not work with --port"))
	}
	c.jobs = max(c.jobs, 1)

	n, err := c.learn()
	if err != nil {
		return fail(err)
	}
	fmt.Fprintln(stdout, n.summary())
	every := n.points()
	if len(every) == 0 {
		return fail(errors.New("nothing to test: the program published nothing with QoS 1 or 2. Use --send to test what it receives"))
	}
	cuts := spread(every, c.maxCuts)
	fmt.Fprintf(stdout, "Cutting the connection at %s", plural(len(cuts), "point"))
	if len(cuts) < len(every) {
		fmt.Fprintf(stdout, " of %d (--max-cuts 0 tests all)", len(every))
	}
	fmt.Fprintln(stdout, ", one run for each.")

	all, err := c.tryAll(n, cuts)
	if err != nil {
		return fail(err)
	}
	bad := n.write(stdout, all, *trace)
	if *jsonFile != "" {
		data, err := n.json(all)
		if err == nil {
			err = os.WriteFile(*jsonFile, append(data, '\n'), 0o644)
		}
		if err != nil {
			return fail(err)
		}
	}
	if list := groups(all); *svgFile != "" && len(list) > 0 {
		if err := os.WriteFile(*svgFile, drawing(list[0]), 0o644); err != nil {
			return fail(err)
		}
	}
	if bad > 0 {
		return 1
	}
	return 0
}

// learn runs the program twice without a cut, to know what it does and whether it repeats itself.
func (c *config) learn() (*normalRun, error) {
	a, err := c.normal()
	if err != nil {
		return nil, err
	}
	n := &normalRun{outcome: a}
	if len(important(a.Accepted)) > 0 {
		b, err := c.normal()
		if err != nil {
			return nil, err
		}
		n.repeats = sameMessages(a, b)
	}
	return n, nil
}

func (c *config) tryAll(n *normalRun, cuts []broker.Cut) ([]tried, error) {
	all := make([]tried, len(cuts))
	errs := make([]error, len(cuts))
	next := make(chan int)
	var wg sync.WaitGroup
	for range min(c.jobs, len(cuts)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				o, err := c.run(&cuts[i], n.ready)
				if err != nil {
					errs[i] = err
					continue
				}
				all[i] = tried{cuts[i], o, n.judge(c, cuts[i], o)}
			}
		}()
	}
	for i := range cuts {
		next <- i
	}
	close(next)
	wg.Wait()
	return all, errors.Join(errs...)
}
