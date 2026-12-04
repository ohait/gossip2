package main

// gossip-cli is a terminal client for a gossip server, in the spirit of
// psql: it opens one connection and accepts commands interactively.
//
//	gossip-cli host:port
//
// Every command is also usable one-shot: `gossip-cli host:port get topic id`.
//
// Safety model: the connection is the security boundary (port-forward to
// prod). Mutating commands print the exact target and require confirmation
// when the server is not on localhost, unless --yes is given.

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lib "github.com/ohait/gossip2/lib"
	gossip "github.com/ohait/gossip2/net"
)

func main() {
	yes := flag.Bool("yes", false, "skip confirmations (for scripts)")
	raw := flag.Bool("raw", false, "edit/get msgpack payloads as raw bytes instead of JSON")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `usage: gossip-cli [flags] addr [command [args...]]

commands:
  ls <topic>              list ids with their version and size
  get <topic> <id>        print the current value (msgpack shown as JSON)
  watch <topic>           print events as they arrive (Ctrl-C to stop)
  edit <topic> <id>       open $EDITOR with the current value, CAS on save
  rm <topic> <id>         delete: publish an empty value at the current version
  publish <topic> <id>    publish stdin (or --file) with CAS; --create to create
  help                    this help

flags:
`)
		flag.PrintDefaults()
	}
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	addr := args[0]
	rest := args[1:]

	cli, err := gossip.New(addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect %s: %v\n", addr, err)
		os.Exit(1)
	}
	defer cli.Close()

	if len(rest) == 0 {
		repl(cli, addr, *yes, *raw)
		return
	}
	if err := run(cli, addr, *yes, *raw, rest); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run executes one command (used by one-shot mode and by the REPL).
func run(cli gossip.Client, addr string, yes bool, rawMode bool, args []string) error {
	if len(args) == 0 {
		return errors.New("empty command")
	}
	switch args[0] {
	case "ls":
		if len(args) != 2 {
			return errors.New("usage: ls <topic>")
		}
		return cmdLS(cli, args[1])
	case "get":
		topic, id, err := target(args[1:])
		if err != nil {
			return err
		}
		return cmdGet(cli, topic, id, rawMode)
	case "watch":
		if len(args) != 2 {
			return errors.New("usage: watch <topic>")
		}
		return cmdWatch(cli, args[1])
	case "edit":
		topic, id, err := target(args[1:])
		if err != nil {
			return err
		}
		return cmdEdit(cli, addr, yes, rawMode, topic, id)
	case "rm":
		topic, id, err := target(args[1:])
		if err != nil {
			return err
		}
		return cmdRM(cli, addr, yes, topic, id)
	case "publish":
		fs := flag.NewFlagSet("publish", flag.ContinueOnError)
		file := fs.String("file", "", "read payload from file (default stdin)")
		create := fs.Bool("create", false, "allow creating a new id (old=0)")
		rest := args[1:]
		// accept flags before or after the positional args
		var pos []string
		for i := 0; i < len(rest); {
			a := rest[i]
			if a == "--file" && i+1 < len(rest) {
				*file = rest[i+1]
				i += 2
				continue
			}
			if strings.HasPrefix(a, "--file=") {
				*file = strings.TrimPrefix(a, "--file=")
				i++
				continue
			}
			if a == "--create" {
				*create = true
				i++
				continue
			}
			pos = append(pos, a)
			i++
		}
		pt, pid, err := target(pos)
		if err != nil {
			return err
		}
		return cmdPublish(cli, addr, yes, *file, *create, pt, pid)
	case "help", "?":
		fmt.Fprintln(os.Stdout, helpText)
		return nil
	default:
		return fmt.Errorf("unknown command %q (try help)", args[0])
	}
}

// target parses the topic/id pair from the arguments after the command
// name. It accepts "topic/id" as a single argument (the format watch and
// ls print) or as two separate arguments. An id containing "/" must use
// the two-argument form.
func target(args []string) (topic, id string, err error) {
	switch len(args) {
	case 1:
		topic, id, err = splitTopicID(args[0])
		if err != nil {
			return "", "", err
		}
		if id == "" {
			return "", "", errors.New("missing id: use <topic> <id> or <topic>/<id>")
		}
		return topic, id, nil
	case 2:
		return args[0], args[1], nil
	default:
		return "", "", errors.New("usage: <command> <topic> <id> or <command> <topic>/<id>")
	}
}

// splitTopicID splits "topic/id" at the first "/".
func splitTopicID(s string) (topic, id string, err error) {
	i := strings.Index(s, "/")
	if i < 0 {
		return "", "", fmt.Errorf("%q: expected <topic>/<id> or two arguments", s)
	}
	topic, id = s[:i], s[i+1:]
	if topic == "" || id == "" {
		return "", "", fmt.Errorf("%q: empty topic or id", s)
	}
	return topic, id, nil
}

const helpText = `commands:
  ls <topic>              list ids with their version and size
  get <topic> <id>        print the current value
  watch <topic>           print events as they arrive (Ctrl-C to stop)
  edit <topic> <id>       open $EDITOR with the current value, CAS on save
  rm <topic> <id>         delete: publish an empty value at the current version
  publish <topic> <id>    publish stdin (or --file) with CAS; --create to create
  help                    this help`

// snapshot collects the replayed state of a topic. Subscribe replays all
// records then delivers live events; we wait for the replay to finish
// (Subscribe returns after the replay ACK) and keep the last version per id.
type snapshot struct {
	mu   sync.Mutex
	ids  map[string]record
	done chan struct{}
}

type record struct {
	id   string
	v    lib.Version
	data []byte
}

func collect(cli gossip.Client, topic string, timeout time.Duration) (*snapshot, error) {
	s := &snapshot{ids: map[string]record{}, done: make(chan struct{})}
	var once sync.Once
	finish := func() { once.Do(func() { close(s.done) }) }

	_, err := cli.Subscribe(topic, func(topic, id string, v lib.Version, data []byte) error {
		s.mu.Lock()
		if old, ok := s.ids[id]; !ok || old.v < v {
			s.ids[id] = record{id: id, v: v, data: data}
		}
		s.mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Subscribe returns after the replay ACK on the TCP client; on the local
	// client the replay is synchronous. Either way, by the time Subscribe
	// returns the snapshot is complete for the TCP path.
	finish()

	select {
	case <-s.done:
	case <-time.After(timeout):
		return nil, fmt.Errorf("timed out waiting for replay of %q", topic)
	}
	return s, nil
}

func cmdLS(cli gossip.Client, topic string) error {
	s, err := collect(cli, topic, 10*time.Second)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ids) == 0 {
		fmt.Printf("topic %q: no records\n", topic)
		return nil
	}
	ids := make([]string, 0, len(s.ids))
	for id := range s.ids {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fmt.Printf("%-40s %22s %8s\n", "ID", "VERSION", "SIZE")
	for _, id := range ids {
		r := s.ids[id]
		fmt.Printf("%-40s %22d %8d\n", id, r.v, len(r.data))
	}
	return nil
}

func cmdGet(cli gossip.Client, topic, id string, rawMode bool) error {
	s, err := collect(cli, topic, 10*time.Second)
	if err != nil {
		return err
	}
	s.mu.Lock()
	r, ok := s.ids[id]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("id %q not found in topic %q", id, topic)
	}
	data, err := renderValue(r.data, rawMode)
	if err != nil {
		return err
	}
	os.Stdout.Write(data)
	if len(data) > 0 && data[len(data)-1] != '\n' {
		fmt.Println()
	}
	fmt.Fprintf(os.Stderr, "# topic=%s id=%s v=%d size=%d\n", topic, id, r.v, len(r.data))
	return nil
}

// renderValue formats a stored payload for display: msgpack payloads are
// shown as JSON (with $bin tags for binary), everything else is shown raw.
// rawMode forces raw output even for msgpack.
func renderValue(data []byte, rawMode bool) ([]byte, error) {
	if rawMode {
		return data, nil
	}
	if v, ok, err := msgpackToJSON(data); ok && err == nil {
		out, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	return data, nil
}

func cmdWatch(cli gossip.Client, topic string) error {
	unsub, err := cli.Subscribe(topic, func(topic, id string, v lib.Version, data []byte) error {
		ts := time.Now().Format("15:04:05.000")
		fmt.Printf("%s %s/%s v=%d %dB %s\n", ts, topic, id, v, len(data), preview(data))
		return nil
	})
	if err != nil {
		return err
	}
	defer unsub()
	fmt.Fprintln(os.Stderr, "# watching, Ctrl-C to stop")
	select {}
}

func preview(data []byte) string {
	const max = 60
	s := string(data)
	if len(s) > max {
		s = s[:max] + "…"
	}
	return strconv.Quote(s)
}

// confirm asks the user before a mutation when the server is not local.
func confirm(addr string, yes bool, format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	if yes {
		fmt.Fprintf(os.Stderr, "# %s (--yes)\n", msg)
		return nil
	}
	host, _, err := splitHostPort(addr)
	if err == nil && isLocal(host) {
		return nil // local server: no confirmation needed
	}
	fmt.Fprintf(os.Stderr, "%s\nProceed? [y/N] ", msg)
	r := bufio.NewReader(os.Stdin)
	line, _ := r.ReadString('\n')
	line = strings.TrimSpace(strings.ToLower(line))
	if line != "y" && line != "yes" {
		return errors.New("aborted")
	}
	return nil
}

func splitHostPort(addr string) (string, string, error) {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[:i], addr[i+1:], nil
	}
	return addr, "", nil
}

func isLocal(host string) bool {
	switch host {
	case "localhost", "127.0.0.1", "::1", "[::1]", "":
		return true
	}
	return false
}

// fetch returns the current record for topic/id, or nil when absent.
func fetch(cli gossip.Client, topic, id string) (*record, error) {
	s, err := collect(cli, topic, 10*time.Second)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ids[id]
	if !ok {
		return nil, nil
	}
	return &r, nil
}

func cmdEdit(cli gossip.Client, addr string, yes bool, rawMode bool, topic, id string) error {
	r, err := fetch(cli, topic, id)
	if err != nil {
		return err
	}
	if r == nil {
		return fmt.Errorf("id %q not found in topic %q (use publish --create to create it)", id, topic)
	}

	// Pick the editor format: msgpack payloads are edited as JSON and
	// re-encoded on save; everything else is edited raw. --raw forces raw
	// even for msgpack (e.g. to inspect the exact bytes).
	format := "raw"
	content := r.data
	if !rawMode {
		if v, ok, err := msgpackToJSON(r.data); ok && err == nil {
			out, err := json.MarshalIndent(v, "", "  ")
			if err == nil {
				format = "json"
				content = append(out, '\n')
			}
		}
	}
	if err := confirm(addr, yes, "edit %s/%s (v=%d, %dB, %s)", topic, id, r.v, len(r.data), format); err != nil {
		return err
	}

	editor := os.Getenv("EDITOR")
	if editor == "" {
		editor = "vi"
	}
	ext := ".bin"
	if format == "json" {
		ext = ".json"
	}
	tmp, err := os.CreateTemp("", "gossip-edit-*"+ext)
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(content); err != nil {
		tmp.Close()
		return err
	}
	tmp.Close()

	cmd := exec.Command(editor, tmp.Name())
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("editor %q: %w", editor, err)
	}
	edited, err := os.ReadFile(tmp.Name())
	if err != nil {
		return err
	}

	// Re-encode JSON edits back to msgpack before the CAS write.
	if format == "json" {
		edited, err = jsonToMsgpack(edited)
		if err != nil {
			return fmt.Errorf("re-encode failed, nothing written: %w", err)
		}
	}

	// CAS on the version we read: if someone else wrote in the meantime,
	// the publish fails and we do not clobber their change.
	v, err := cli.Publish(topic, id, r.v, edited)
	if err != nil {
		var cas lib.CASFailed
		if errors.As(err, &cas) {
			return fmt.Errorf("CAS failed: %q changed under you (given v=%d, now v=%d); re-run edit to fetch the new version", id, cas.Given, cas.Expected)
		}
		return err
	}
	fmt.Fprintf(os.Stderr, "# wrote %s/%s v=%d (%dB)\n", topic, id, v, len(edited))
	return nil
}

func cmdRM(cli gossip.Client, addr string, yes bool, topic, id string) error {
	r, err := fetch(cli, topic, id)
	if err != nil {
		return err
	}
	if r == nil {
		return fmt.Errorf("id %q not found in topic %q", id, topic)
	}
	if err := confirm(addr, yes, "rm %s/%s (v=%d, %dB) — publishes an empty value", topic, id, r.v, len(r.data)); err != nil {
		return err
	}
	if !yes {
		fmt.Fprintf(os.Stderr, "current value: %s\n", preview(r.data))
		fmt.Fprintf(os.Stderr, "type the id to confirm: ")
		r2 := bufio.NewReader(os.Stdin)
		line, _ := r2.ReadString('\n')
		if strings.TrimSpace(line) != id {
			return errors.New("aborted")
		}
	}
	v, err := cli.Publish(topic, id, r.v, nil) // empty = tombstone
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "# tombstoned %s/%s v=%d\n", topic, id, v)
	return nil
}

func cmdPublish(cli gossip.Client, addr string, yes bool, file string, create bool, topic, id string) error {
	var data []byte
	var err error
	if file != "" && file != "-" {
		data, err = os.ReadFile(file)
	} else {
		data, err = io.ReadAll(os.Stdin)
	}
	if err != nil {
		return err
	}

	var old lib.Version
	if create {
		old = 0 // skip CAS: create or overwrite blindly
	} else {
		r, err := fetch(cli, topic, id)
		if err != nil {
			return err
		}
		if r == nil {
			return fmt.Errorf("id %q not found in topic %q (use --create)", id, topic)
		}
		old = r.v
	}
	if err := confirm(addr, yes, "publish %s/%s old=%d (%dB)", topic, id, old, len(data)); err != nil {
		return err
	}
	v, err := cli.Publish(topic, id, old, data)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "# wrote %s/%s v=%d (%dB)\n", topic, id, v, len(data))
	return nil
}

// repl is the interactive mode: a prompt loop with line editing.
func repl(cli gossip.Client, addr string, yes bool, rawMode bool) {
	fmt.Printf("gossip-cli connected to %s — type help, Ctrl-D to quit\n", addr)
	sc := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("gossip> ")
		if !sc.Scan() {
			fmt.Println()
			return
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if line == "quit" || line == "exit" || line == "q" {
			return
		}
		args, err := shellFields(line)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			continue
		}
		if err := run(cli, addr, yes, rawMode, args); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
	}
}

// shellFields splits a command line respecting single and double quotes.
func shellFields(line string) ([]string, error) {
	var out []string
	var cur strings.Builder
	inSingle, inDouble, started := false, false, false
	flush := func() {
		if started {
			out = append(out, cur.String())
			cur.Reset()
			started = false
		}
	}
	for _, r := range line {
		switch {
		case inSingle:
			if r == '\'' {
				inSingle = false
			} else {
				cur.WriteRune(r)
			}
		case inDouble:
			if r == '"' {
				inDouble = false
			} else {
				cur.WriteRune(r)
			}
		case r == '\'':
			inSingle, started = true, true
		case r == '"':
			inDouble, started = true, true
		case r == ' ' || r == '\t':
			flush()
		default:
			cur.WriteRune(r)
			started = true
		}
	}
	flush()
	if inSingle || inDouble {
		return nil, errors.New("unbalanced quote")
	}
	return out, nil
}

// editorPath resolves $EDITOR for display purposes.
func editorPath() string {
	e := os.Getenv("EDITOR")
	if e == "" {
		return "vi"
	}
	if p, err := exec.LookPath(e); err == nil {
		return p
	}
	return e
}

var _ = editorPath
