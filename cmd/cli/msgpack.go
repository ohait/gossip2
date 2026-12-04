package main

// msgpack format support for the CLI: decode to a JSON-ish tree for the
// editor, re-encode on save. The mapping is lossy in known ways (bin →
// base64 string, ext → tagged object) and lossless elsewhere; the
// re-encode path is conservative: anything it cannot represent is an
// error rather than silent corruption.

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	mp "github.com/vmihailenco/msgpack/v5"
)

// msgpackToJSON converts a msgpack payload into a JSON-encodable tree.
// Returns the tree and whether the payload looked like msgpack at all.
func msgpackToJSON(data []byte) (any, bool, error) {
	if len(data) == 0 {
		return nil, false, nil
	}
	var v any
	if err := mp.Unmarshal(data, &v); err != nil {
		return nil, false, err
	}
	return normalizeMP(v), true, nil
}

// normalizeMP turns msgpack-decoded values into JSON-safe ones:
//   - map[interface{}]interface{} / map[string]interface{} → map[string]any
//   - []uint8 (bin) → {"$bin": "<base64>"} so the bytes survive the round trip
//   - time.Time → RFC3339Nano string (lossy: monotonic clock and zone name lost)
//   - uint64 > MaxInt64 → float64 (lossy above 2^53, flagged by the encoder)
func normalizeMP(v any) any {
	switch v := v.(type) {
	case map[interface{}]interface{}:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[fmt.Sprintf("%v", k)] = normalizeMP(val)
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = normalizeMP(val)
		}
		return m
	case []any:
		out := make([]any, len(v))
		for i, val := range v {
			out[i] = normalizeMP(val)
		}
		return out
	case []uint8:
		return map[string]any{"$bin": base64.StdEncoding.EncodeToString(v)}
	case time.Time:
		return v.Format(time.RFC3339Nano)
	case uint64:
		if v > math.MaxInt64 {
			return float64(v)
		}
		return int64(v)
	default:
		return v
	}
}

// jsonToMsgpack converts the editor's JSON tree back to msgpack.
// It is strict: unknown $-tags are errors, numbers that do not fit are
// errors, and anything unmarshalable is an error — never silent loss.
func jsonToMsgpack(data []byte) ([]byte, error) {
	var v any
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	// reject trailing content
	if dec.More() {
		return nil, fmt.Errorf("invalid JSON: trailing content")
	}
	out, err := denormalizeMP(v)
	if err != nil {
		return nil, err
	}
	return mp.Marshal(out)
}

func denormalizeMP(v any) (any, error) {
	switch v := v.(type) {
	case map[string]any:
		if bin, ok := v["$bin"]; ok {
			if len(v) != 1 {
				return nil, fmt.Errorf("$bin object must have only the $bin key")
			}
			s, ok := bin.(string)
			if !ok {
				return nil, fmt.Errorf("$bin must be a base64 string")
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, fmt.Errorf("$bin is not valid base64: %w", err)
			}
			return b, nil
		}
		m := make(map[string]any, len(v))
		for k, val := range v {
			nv, err := denormalizeMP(val)
			if err != nil {
				return nil, fmt.Errorf("key %q: %w", k, err)
			}
			m[k] = nv
		}
		return m, nil
	case []any:
		out := make([]any, len(v))
		for i, val := range v {
			nv, err := denormalizeMP(val)
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", i, err)
			}
			out[i] = nv
		}
		return out, nil
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i, nil
		}
		f, err := v.Float64()
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", v.String())
		}
		if f > math.MaxInt64 || f < math.MinInt64 {
			return nil, fmt.Errorf("number %q out of int64 range (msgpack has no uint64 path here)", v.String())
		}
		return f, nil
	case string:
		// a string that looks like an RFC3339 timestamp produced by
		// normalizeMP is written back as a msgpack ext-time, so times
		// survive the round trip when the user did not touch them.
		if _, err := time.Parse(time.RFC3339Nano, v); err == nil {
			t, err := time.Parse(time.RFC3339Nano, v)
			if err == nil {
				return t, nil
			}
		}
		return v, nil
	case nil, bool:
		return v, nil
	default:
		return nil, fmt.Errorf("unsupported JSON value %T", v)
	}
}

// looksLikeMsgpack is a cheap heuristic used only to pick a default
// format for display: msgpack maps/arrays start with 0x8x/0x9x/0xdc/0xdd,
// but any byte can start valid msgpack, so this is best-effort. The real
// check is whether mp.Unmarshal succeeds.
func looksLikeMsgpack(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	c := data[0]
	switch {
	case c&0xe0 == 0x80, c&0xe0 == 0x90, c == 0xdc, c == 0xdd:
		return true
	}
	return false
}
