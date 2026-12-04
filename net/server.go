package gossip

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/ohait/forego/utils/prom"
	"github.com/ohait/gossip2/enc"
	lib "github.com/ohait/gossip2/lib"
)

var openConns = prom.Register("gossip2_open_conns", &prom.Gauge{
	Labels: []string{"addr"},
})

var connDur = prom.Register("gossip2_conn_duration_seconds", &prom.Histogram{
	Labels: []string{"addr"},
})

// how long a publish request took, by outcome: CAS + log write + synchronous
// fanout to subscriber handlers. A slow consumer handler blocks the publisher,
// and this is where it shows up. state is "ok", "fail" (CAS race — the
// contention signal) or "error" (infra failure, e.g. disk). Read the duration
// for "ok"; the count is meaningful for all three. Replaces the old casCount.
var publishDur = prom.Register("gossip2_publish_duration_seconds", &prom.Histogram{
	Labels: []string{"topic", "state"},
})

// how many signals
var signalCount = prom.Register("gossip2_signal_count", &prom.Counter{
	Labels: []string{"topic"},
})

// how long a subscribe replay took: the only O(n) op on the request path,
// and it runs on every reconnect — the first thing to check when subscribes
// get slow
var subscribeDur = prom.Register("gossip2_subscribe_duration_seconds", &prom.Histogram{
	Labels: []string{"topic"},
})

// topicLabel normalizes a topic for use as a metric label. Per-entity topics
// like "notification:<user>" or "thread:<folder>" collapse to their class —
// separator included, so "folder" and "folder:" stay distinct — to bound
// cardinality. Topics without a separator pass through unchanged. Only the
// metric label is normalized; routing and storage keep the full topic.
func topicLabel(topic string) string {
	if i := strings.IndexAny(topic, ":/"); i >= 0 {
		return topic[:i+1] // keep the separator
	}
	return topic
}

type Server struct {
	Client    lib.Client
	listeners []net.Listener
	closing   chan struct{}
}

func (s *Server) Shutdown() {
	enc.LOG("shutting down...")
	for _, l := range s.listeners {
		l.Close() // stop accepting new connections
	}
	close(s.closing)
}

// Listen starts the server and listens for incoming connections
// blocks until the server is stopped
func (s *Server) Listen(addr string) error {
	if s.closing == nil {
		s.closing = make(chan struct{})
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}
	go func() {
		defer l.Close()
		for {
			conn, err := l.Accept()
			if err != nil {
				enc.LOG("accept error: %v", err)
			}
			enc.LOG("accepted connection from %s", conn.RemoteAddr())
			go func() {
				openConns.Counter(addr).Inc(1)
				defer openConns.Counter(addr).Dec(1)
				defer connDur.ObserveSince(time.Now(), addr)
				err := s.handle(conn)
				if err != nil {
					enc.LOG("client fatal error: %v", err)
				}
			}()
		}
	}()
	return nil
}

type conn struct {
	queue chan msg
	gone  chan struct{}
	conn  net.Conn
	buf   enc.Buffer
	subs  map[uint64]func()
	cli   rawClient
}

func (s *Server) handle(socket net.Conn) error {
	conn := &conn{
		queue: make(chan msg, 100),
		gone:  make(chan struct{}),
		conn:  socket,
		buf:   enc.Buffer{ReadWriter: socket},
		subs:  map[uint64]func(){},
		cli:   s.Client.(rawClient),
	}
	defer socket.Close()
	defer close(conn.gone)

	defer func() {
		for _, unsub := range conn.subs {
			unsub()
		}
	}()

	// GSP2 handshake: the client sends "GSP2" first, the server echoes it back.
	if _, err := conn.buf.Write([]byte("GSP2")); err != nil {
		return fmt.Errorf("failed to send handshake: %w", err)
	}

	enc.LOG("waiting for handshake...")
	var head [4]byte
	if _, err := io.ReadFull(&conn.buf, head[:]); err != nil {
		if errors.Is(err, io.EOF) {
			// client disconnected before sending the handshake (k8s probe?)
			return nil
		}
		return fmt.Errorf("failed to read handshake: %w", err)
	}
	if string(head[:]) != "GSP2" {
		return fmt.Errorf("invalid handshake: %q", string(head[:]))
	}

	go func() {
		defer conn.conn.Close()
		for {
			select {
			case <-s.closing:
				enc.LOG("closing...")
				// TODO we should consider sending a BYE message and be graceful
				return
			case <-conn.gone:
				return
			case msg := <-conn.queue:
				err := msg.write(&conn.buf)
				if err != nil {
					enc.LOG("write error: %v", err)
					return
				}
			}
		}
	}()

	for {
		var req msg
		err := req.read(&conn.buf)
		if err != nil {
			return fmt.Errorf("failed to read request: %w", err)
		}
		res := msg{cmd: ack, rid: req.rid}
		err = conn.handleOne(&req, &res)

		if res.rid != 0 {
			// with a RID, errors are sent back to the client
			if err != nil {
				DBG("ERROR sent to client: %v", err)
				res.cmd = nack
				var casErr lib.CASFailed
				if errors.As(err, &casErr) {
					res.message = encodeCASFailed(casErr)
				} else {
					res.message = []byte(err.Error())
				}
			}
			select {
			case <-conn.gone:
				return io.ErrClosedPipe
			case conn.queue <- res:
			}
		} else if err != nil {
			// otherwise, errors are logged and connection is closed
			return fmt.Errorf("failed to handle request: %w", err)
		}
	}
}

func (conn *conn) handleOne(req, res *msg) (err error) {
	switch req.cmd {

	case event:
		signalCount.Observe(1, topicLabel(req.topic))
		return conn.cli.SignalRaw(req.topic, req.id, req.message)

	case publish:
		start := time.Now()
		res.v, err = conn.cli.PublishRaw(req.topic, req.id, req.v, req.message)
		state := "ok"
		if err != nil {
			var casErr lib.CASFailed
			if errors.As(err, &casErr) {
				state = "fail" // CAS race: stale version, the contention signal
			} else {
				state = "error" // infra failure (disk write, etc.)
			}
		}
		publishDur.ObserveSince(start, topicLabel(req.topic), state)
		if err != nil {
			return fmt.Errorf("failed to publish %s/%s: %w", req.topic, req.id, err)
		}
		return nil

	case subscribe:
		if _, ok := conn.subs[req.rid]; ok {
			return fmt.Errorf("already subscribed with id: %q", req.rid)
		}
		var unsub func()
		start := time.Now()
		unsub, err = conn.cli.SubscribeRaw(req.topic,
			func(topic, id string, v Version, message []byte) error {
				select {
				case <-conn.gone:
					return io.ErrClosedPipe
				case conn.queue <- msg{
					rid: req.rid, // we broadcast to the same RID as the subscribe
					cmd: event, topic: topic,
					id: id, v: v,
					message: message,
				}: 
				}
				return nil
			})
		subscribeDur.ObserveSince(start, topicLabel(req.topic))
		if err != nil {
			return fmt.Errorf("failed to subscribe to %s: %w", req.topic, err)
		}
		conn.subs[req.rid] = unsub
		return nil

	case unsubscribe:
		if unsub, ok := conn.subs[req.rid]; ok {
			unsub()
			delete(conn.subs, req.rid)
		}
		return nil

	case lock:
		lr, err := decodeLockReq(req.message)
		if err != nil {
			return err
		}
		expire, timeout := time.Unix(0, lr.Expire), time.Duration(lr.Timeout)
		if err := lib.ValidateLockKey(req.id); err != nil {
			return err
		}
		if err := lib.ValidateExpire(expire, time.Now()); err != nil {
			return err
		}
		if err := lib.ValidateTimeout(timeout); err != nil {
			return err
		}
		v, wake, ok := conn.cli.Acquire(req.id, expire)
		if !ok {
			// not an error the client should give up on: v carries the instant
			// the key becomes free, and the client retries at that moment.
			res.v = Version(wake.UnixNano())
			return fmt.Errorf("key %q is locked until %s", req.id, wake.Format(time.RFC3339Nano))
		}
		res.v = v
		return nil

	case lockExtend:
		lr, err := decodeLockReq(req.message)
		if err != nil {
			return err
		}
		expire := time.Unix(0, lr.Expire)
		if err := lib.ValidateLockKey(req.id); err != nil {
			return err
		}
		if err := lib.ValidateExpire(expire, time.Now()); err != nil {
			return err
		}
		v, _, err := conn.cli.ExtendLock(req.id, req.v, expire)
		if err != nil {
			return err
		}
		res.v = v
		return nil

	case lockRelease:
		if err := lib.ValidateLockKey(req.id); err != nil {
			return err
		}
		return conn.cli.ReleaseLock(req.id, req.v)

	default:
		return fmt.Errorf("unknown command: %v", req.cmd)
	}
}

type rawClient interface {
	lib.Client
	PublishRaw(topic string, id string, v Version, data []byte) (Version, error)
	SignalRaw(topic string, id string, data []byte) error
	SubscribeRaw(topic string, h lib.Handler) (func(), error)
	Acquire(key string, expire time.Time) (Version, time.Time, bool)
	ExtendLock(key string, v Version, expire time.Time) (Version, time.Time, error)
	ReleaseLock(key string, v Version) error
}
