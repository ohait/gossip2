# gossip2

A pub/sub service over TCP with durable compare-and-swap publishes and transient signals. `Publish` records state in binary log files and broadcasts it; `Signal` broadcasts without writing to disk.

## API

### Client Interface

```go
type Client interface {
    Signal(topic string, id string, data []byte) error
    Publish(topic string, id string, old Version, data []byte) (Version, error)
    Subscribe(topic string, h Handler) (func(), error)
    TryLock(key string, expire time.Time) (*LockHandle, error)
    Close() error
}

type Handler func(topic string, id string, v Version, data []byte) error
```

#### `Signal(topic, id, data)`

Broadcasts a transient message to all subscribers of a topic. Signals are not written to the log and are delivered with version `0`.

#### `Publish(topic, id, old, data)`

Publishes a message with Compare-And-Swap semantics. The `old` parameter is the expected current version for the given topic+id. If `old` is non-zero and doesn't match the current version, `CASFailed` is returned. Otherwise, the message is stored and a new version is returned.

Use `old = 0` to skip the CAS check and always publish.

#### `Subscribe(topic, handler)`

Subscribes to messages on a topic. The handler is called for each message published to the topic. Returns an unsubscribe function that should be called to stop receiving messages.

On subscribe, the server replays all stored records for the topic to the handler before delivering new ones; `Subscribe` returns after the replay completes. Replay may arrive out of order per id, so consumers should track versions and ignore stale updates.

#### `Close()`

Closes the client and releases its network connection or open log files. Call it when the client is no longer needed. Closing a client also releases the locks it still holds.

### Locks

`TryLock(key, expire)` is a short-lived, in-memory lease on a key. `expire` is an absolute deadline: the lease ends at that instant. It never waits: when the key is held it returns a nil handle and a nil error, so contention is an expected outcome rather than a failure. Errors are reserved for real problems (bad arguments, a closed client). Locks are not persisted: a server restart wipes them.

```go
handle, err := cli.TryLock("shipment-42", time.Now().Add(30*time.Second))
if err != nil {
    return err // real failure, not contention
}
if handle == nil {
    return nil // another holder owns the key
}
defer handle.Release()

// do work, keep the lease alive if it is long running
if err := handle.Extends(time.Now().Add(30 * time.Second)); err != nil {
    return err // the lease is gone
}
```

```go
handle.Key()      string
handle.Expired()  bool      // local, approximate: the server is authoritative
handle.Deadline() time.Time // local view of when the lease expires
handle.Extends(expire time.Time) error // renew until expire; fails once the lease is dead
handle.Release()  error     // free the key immediately
```

A lease is held until `expire` and then enters a fixed cooldown (independent of the lease length) during which nobody can take the key. The window is 30 seconds unless the client is built with a different `LockGrace`, and it must be set explicitly — a config with no grace is refused rather than defaulted. Expiry is terminal: an expired lease can neither be extended nor released. An explicit `Release()` skips the cooldown. Ownership is proven by a CAS version the handle carries internally, so a handle survives a reconnect: the lease lives in the server, not in the connection.

`Extends` never shortens a lease: the server takes `max(current deadline, expire)`. Because `expire` is absolute and interpreted on the server's clock, a client whose clock runs fast can stretch a lease (bounded by `MaxLockTTL`) and a slow one gets a shorter lease.

Treat `expire` as failure protection, not as an estimate of the work: set it conservatively, and let long-running work call `Extends` to stay alive. The cost of a generous `expire` lands after a crash — the key stays quarantined until `expire + grace`.

A client sees its own held key as contended: reentrancy is not part of the API, and a second `TryLock` on a key the same client holds returns a nil handle.

### Version Type

`Version` is a `uint64` assigned to each durable publish. It is monotonic for successive updates of a topic+id and enables optimistic concurrency control via CAS.

### CASFailed Error

Returned by `Publish` when the expected version doesn't match. Contains the `Given` (expected) and `Expected` (actual) versions.

### Reorder Helper

`Reorder(h Handler) Handler` returns a handler that filters out-of-order messages, ensuring handlers only receive the latest version of each message ID per topic.

## Usage

### As a Library

```go
import (
    "log"
    "github.com/ohait/gossip2/lib"
)

func main() {
    cli, err := lib.Config{
        Folder:    "/path/to/log/folder",
        LockGrace: lib.DefaultGrace, // required: there is no implicit grace
    }.New()
    if err != nil {
        log.Fatal(err)
    }
    defer cli.Close()

    // Publish a message (version 0 = no CAS check)
    v, err := cli.Publish("news", "article-1", 0, []byte("Hello world"))
    if err != nil {
        log.Fatal(err)
    }
    LOG("published with version %d", v)

    // Subscribe to messages
    unsub, err := cli.Subscribe("news", func(topic, id string, v uint64, data []byte) error {
        LOG("[%s] %s: %s", topic, id, string(data))
        return nil
    })
    if err != nil {
        log.Fatal(err)
    }
    defer unsub()

    // Signal a message (no CAS, always succeeds)
    cli.Signal("alerts", "alert-1", []byte("Server needs restart"))

    // Lock a key for 30 seconds, waiting at most 5 minutes for it
    h, err := cli.Lock("shipment-42", 30*time.Second, 5*time.Minute)
    if err != nil {
        log.Fatal(err)
    }
    defer h.Release()
}
```

### Running as a TCP Server

```
gossip2 [-l addr] [-metrics addr] [-lock-grace duration] folder
```

- `folder` — directory for log files
- `-l addr` — listen address (default: `localhost:1337`)
- `-metrics addr` — HTTP address for `/metrics`, `/healthz`, `/ready` (e.g. `:8080`); empty disables it
- `-lock-grace` — quarantine window after a lock lease expires (default: `30s`)

**Example:**
```bash
./gossip2 /var/lib/gossip2
./gossip2 -l :9000 /var/lib/gossip2
```

## Metrics

Pass `-metrics addr` (e.g. `-metrics :8080`) to serve Prometheus metrics over
HTTP; the same endpoint also exposes `/healthz` and `/ready` (plain 200s).
Empty (the default) disables it. Metrics are emitted by the server only.

### Topic labels are truncated

Metrics labelled by `topic` normalize the topic to bound cardinality: a topic
containing `:` or `/` is truncated at the first such separator, keeping the
separator. Per-entity topics like `notification:<user>` or `thread:<folder>`
collapse to `notification:` and `thread:`; topics without a separator
(`folder`, `subject`, `jobs`, `folder-views`) pass through unchanged. This
affects only metric labels — routing and storage use the full topic.

### Metrics

| Metric | Type | Labels | Notes |
|---|---|---|---|
| `gossip2_open_conns` | gauge | `addr` | open connections |
| `gossip2_conn_duration_seconds` | histogram | `addr` | connection lifetime |
| `gossip2_publish_duration_seconds` | histogram | `topic`, `state` | `state`: `ok` / `fail` (CAS race) / `error` (infra); read duration for `ok`, count for all |
| `gossip2_signal_count` | counter | `topic` | signals |
| `gossip2_subscribe_duration_seconds` | histogram | `topic` | subscribe/replay latency |
| `gossip2_startup_duration_seconds` | histogram | — | `Config.New` (log open + V1→V2 convert) |
| `gossip2_lock_release_duration_seconds` | histogram | `state` | `released` or `grace` (expired); expired measured to deadline |
| `gossip2_locks_expired_count` | counter | — | leases expired without release |
| `gossip2_compact_duration_seconds` | histogram | — | compaction tick (most are no-ops) |
| `gossip2_lock_acquire_duration_seconds` | histogram | `state` | not yet wired — pending blocking acquire |

## Running Tests

```bash
go test ./...
```

## License

MIT License - see [LICENSE](LICENSE) file.
