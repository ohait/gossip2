package gossip

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ohait/forego/utils/prom"
	"github.com/ohait/gossip2/enc"
)

// how long Config.New took: log open + V1→V2 conversion, the server's
// startup cost. One sample per process start — watch for regressions
// across deploys (e.g. log folder bloat slowing restarts).
var startupDur = prom.Register("gossip2_startup_duration_seconds", &prom.Histogram{})

type Client interface {
	Signal(topic string, id string, data []byte) error
	Publish(topic string, id string, old Version, data []byte) (Version, error)
	// Subscribe registers h for the topic and returns an unsubscribe
	// function. It replays all existing records for the topic synchronously:
	// the handler receives every stored record first, then live messages.
	// The call returns only once the replay is complete (and ACKed by the
	// server for TCP clients). There is no timeout or context: a large or
	// slow topic blocks the caller indefinitely.
	//
	// Replay order across ids is arbitrary (Go map iteration in
	// idx.SubscribeRaw), so handlers must apply their own version checks.
	// The TCP client drops stale versions itself via sub.accept (see the
	// "message might be out of order" note in net/client.go).
	Subscribe(topic string, h Handler) (func(), error)
	// TryLock acquires a lease on key until expire without waiting. When the
	// key is held it returns a nil handle and a nil error.
	TryLock(key string, expire time.Time) (*LockHandle, error)
	Close() error
}

type Version = enc.Version

type Handler func(topic string, id string, v Version, data []byte) error

// CASFailed is returned when a Compare-And-Swap check fails
type CASFailed struct {
	Given    Version
	Expected Version
}

func (e CASFailed) Error() string {
	return fmt.Sprintf("CAS Failed: given %v but expected %v", e.Given, e.Expected)
}

// temporary until we deploy in dev/prod
func convertV1(path string) (string, error) {
	enc.LOG("converting %q to v2...", path)
	f1, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f1.Close()
	newPath := strings.TrimSuffix(path, ".bin") + ".v2"
	f2, err := os.Create(newPath)
	if err != nil {
		return "", err
	}
	defer f2.Close()
	buf := &enc.Buffer{ReadWriter: f2}
	if err := buf.WriteFull([]byte("GSP2")); err != nil {
		return "", err
	}
	err = enc.ReadV1(f1, func(topic, id string, v Version, data []byte) error {
		raw, err := enc.Decompress(data)
		if err != nil {
			// gossip v1 is compressed only when working server, while
			// not local, meaning we can only guess here
			// failing to decompress means we assume it's uncompressed
			raw = data
		}
		compressed, err := enc.Compress(raw)
		if err != nil {
			return err
		}
		_, err = logRecord{
			topic: topic,
			id:    id,
			v:     v,
			data:  compressed,
		}.writeBuf(buf)
		return err
	})
	if err != nil {
		os.Remove(newPath)
		return "", err
	}

	enc.LOG("converted %q to %q", path, newPath)
	return newPath, os.Remove(path)
}

// Config builds a client. Every field must be set: there are no implicit
// defaults, because the ones that matter are safety properties and a silent
// default is how they quietly stop being one.
type Config struct {
	// Folder holds the log files.
	Folder string

	// LockGrace is the quarantine window applied after a lease expires. It is a
	// fixed recovery window rather than a fraction of the lease length: the window covers
	// the previous holder's in-flight work, which has nothing to do with how long
	// the lease was meant to last. A 1s lease gets the same window as a 1h one.
	// Must be positive: a zero grace means no quarantine at all, which is exactly
	// what the window exists to prevent. Use lib.DefaultGrace if you have no
	// reason to pick a number.
	LockGrace time.Duration
}

func (c Config) New() (Client, error) {
	start := time.Now()
	defer startupDur.ObserveSince(start) // observed even on failure: a slow failed start is still signal
	if c.Folder == "" {
		return nil, fmt.Errorf("config: folder is required")
	}
	if c.LockGrace <= 0 {
		return nil, fmt.Errorf("config: LockGrace must be positive (try lib.DefaultGrace)")
	}
	if err := os.MkdirAll(c.Folder, 0o755); err != nil {
		return nil, err
	}
	cli := &idx{
		closed:    make(chan struct{}),
		logFolder: c.Folder,
		locks:     map[string]*lockEntry{},
		hiWater:   map[string]Version{},
		holds:     map[string]*LockHandle{},
		lockGrace: c.LockGrace,
		now:       time.Now,
	}
	err := cli.rangeLogs(func(path string) error {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		var head [4]byte
		_, err = f.Read(head[:])
		if err != nil {
			return err
		}
		f.Close()
		switch string(head[:]) {
		case "GSP1":
			enc.LOG("reading V1 log %q...", path)
			var err error
			path, err = convertV1(path)
			if err != nil {
				return err
			}
		case "GSP2":
			enc.LOG("reading V2 log %q...", path)
		default:
			return fmt.Errorf("unknown log format: %q", string(head[:]))
		}

		l, err := cli.openLog(path)
		if err != nil {
			return err
		}
		cli.sealedLogs = append(cli.sealedLogs, l)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, l := range cli.sealedLogs {
		enc.LOG("log %q has %d/%d stale bytes", l.f.Name(), l.stale.Load(), int(l.total.Load()))
	}
	go func() {
		// housekeeping: compact log files, then prune dead leases. The lease
		// sweep is hygiene only — the acquire path already overwrites dead
		// entries — so it rides the compaction tick instead of its own timer.
		// A dead entry can linger at most one tick; no key is ever handed out
		// too early because of it.
		sleep := 5 * time.Second
		for {
			select {
			case <-time.After(sleep):
			case <-cli.closed:
				return
			}
			if err := cli.compact(); err != nil {
				enc.LOG("compact error: %v", err)
			}
			if n := cli.SweepLocks(); n > 0 {
				enc.LOG("swept %d expired lock(s)", n)
			}
		}
	}()
	return cli, nil
}
