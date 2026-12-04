// Package gossip implements the gossip2 message bus over TCP. It provides a
// Server that accepts client connections and fans messages out to
// subscribers, and a Client that connects to a server.
//
// # Metrics
//
// The Server emits Prometheus metrics, served by the -metrics HTTP endpoint
// (see cmd). Metrics labelled by topic normalize the topic before using it
// as a label: a topic containing ":" or "/" is truncated at the first such
// separator and the separator is kept, so "notification:<user>" becomes
// "notification:". This bounds label cardinality for per-entity topics;
// topics without a separator are unchanged. Only metric labels are affected —
// routing and storage always use the full topic.
package gossip
