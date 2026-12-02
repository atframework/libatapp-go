package etcdcli

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type EtcdResponseHeader struct {
	ClusterID, MemberID uint64
	Revision            int64
	RaftTerm            uint64
}
type EtcdKeyValue struct {
	Key, Value                                  []byte
	CreateRevision, ModRevision, Version, Lease int64
}

func signed(n json.Number) (int64, error) {
	if n == "" {
		return 0, nil
	}
	return n.Int64()
}
func ParseObject(data []byte) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("expected JSON object")
	}
	return obj, nil
}
func UnpackToString(raw json.RawMessage) string {
	var v any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if d.Decode(&v) != nil {
		return ""
	}
	switch x := v.(type) {
	case map[string]any:
		return "[object object]"
	case []any:
		return "[object array]"
	case nil:
		return "null"
	case json.Number:
		if strings.ContainsAny(x.String(), ".eE") {
			if n, e := x.Float64(); e == nil {
				return strconv.FormatFloat(n, 'g', 6, 64)
			}
		}
		return x.String()
	default:
		return fmt.Sprint(v)
	}
}
func PackString(obj map[string]json.RawMessage, key, value string) { obj[key], _ = json.Marshal(value) }
func UnpackString(obj map[string]json.RawMessage, key string) (string, bool) {
	raw, ok := obj[key]
	return UnpackToString(raw), ok
}
func PackBase64(obj map[string]json.RawMessage, key string, value []byte) {
	PackString(obj, key, base64.StdEncoding.EncodeToString(value))
}
func UnpackBase64(obj map[string]json.RawMessage, key string) ([]byte, bool) {
	var value string
	if raw := obj[key]; len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &value) != nil {
		return nil, false
	}
	data, err := base64.StdEncoding.DecodeString(value)
	return data, err == nil
}
func UnpackInt64(obj map[string]json.RawMessage, key string) int64 {
	var n json.Number
	_ = json.Unmarshal(obj[key], &n)
	v, _ := n.Int64()
	return v
}
func UnpackUint64(obj map[string]json.RawMessage, key string) uint64 {
	var n json.Number
	_ = json.Unmarshal(obj[key], &n)
	v, _ := strconv.ParseUint(n.String(), 10, 64)
	return v
}
func UnpackBool(obj map[string]json.RawMessage, key string) bool {
	if bytes.Equal(obj[key], []byte("true")) {
		return true
	}
	return UnpackInt64(obj, key) != 0 || UnpackUint64(obj, key) != 0
}
func (h *EtcdResponseHeader) UnmarshalJSON(b []byte) error {
	obj, err := ParseObject(b)
	if err != nil {
		return err
	}
	*h = EtcdResponseHeader{ClusterID: UnpackUint64(obj, "cluster_id"), MemberID: UnpackUint64(obj, "member_id"), Revision: UnpackInt64(obj, "revision"), RaftTerm: UnpackUint64(obj, "raft_term")}
	return nil
}
func (h EtcdResponseHeader) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		ClusterID uint64 `json:"cluster_id,omitempty"`
		MemberID  uint64 `json:"member_id,omitempty"`
		Revision  int64  `json:"revision,omitempty"`
		RaftTerm  uint64 `json:"raft_term,omitempty"`
	}{h.ClusterID, h.MemberID, h.Revision, h.RaftTerm})
}
func (k *EtcdKeyValue) UnmarshalJSON(b []byte) error {
	obj, err := ParseObject(b)
	if err != nil {
		return err
	}
	k.CreateRevision = UnpackInt64(obj, "create_revision")
	k.ModRevision = UnpackInt64(obj, "mod_revision")
	k.Version = UnpackInt64(obj, "version")
	k.Lease = UnpackInt64(obj, "lease")
	if key, ok := UnpackBase64(obj, "key"); ok {
		k.Key = key
	}
	if value, ok := UnpackBase64(obj, "value"); ok {
		k.Value = value
	}
	return nil
}
func (k EtcdKeyValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Key            []byte `json:"key,omitempty"`
		Value          []byte `json:"value,omitempty"`
		CreateRevision int64  `json:"create_revision,omitempty"`
		ModRevision    int64  `json:"mod_revision,omitempty"`
		Version        int64  `json:"version,omitempty"`
		Lease          int64  `json:"lease,omitempty"`
	}{k.Key, k.Value, k.CreateRevision, k.ModRevision, k.Version, k.Lease})
}

type EtcdWatchEvent uint8

const (
	WatchPut EtcdWatchEvent = iota
	WatchDelete
)

func (t *EtcdWatchEvent) UnmarshalJSON(b []byte) error {
	var name string
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &name); err != nil {
			return err
		}
		switch {
		case strings.EqualFold(name, "DELETE"):
			*t = WatchDelete
		case strings.EqualFold(name, "PUT"):
			*t = WatchPut
		default:
			return fmt.Errorf("unknown etcd event %q", name)
		}
		return nil
	}
	var n int
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	if n == 0 {
		*t = WatchPut
	} else {
		*t = WatchDelete
	}
	return nil
}

type WatchEvent struct {
	Type   EtcdWatchEvent `json:"type"`
	KV     EtcdKeyValue   `json:"kv"`
	PrevKV EtcdKeyValue   `json:"prev_kv"`
}
type WatchResponse struct {
	Header                      EtcdResponseHeader
	WatchID, CompactRevision    int64
	Created, Canceled, Snapshot bool
	Events                      []WatchEvent
}

func (w *WatchResponse) UnmarshalJSON(b []byte) error {
	var wire struct {
		Header            EtcdResponseHeader
		WatchID           json.Number `json:"watch_id"`
		CompactRevision   json.Number `json:"compact_revision"`
		Created, Canceled bool
		Events            []WatchEvent
		Result            json.RawMessage
		Error             json.RawMessage
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	if len(wire.Result) > 0 && !bytes.Equal(wire.Result, []byte("null")) {
		b = wire.Result
		if err := json.Unmarshal(b, &wire); err != nil {
			return err
		}
	}
	if len(wire.Error) > 0 {
		return fmt.Errorf("etcd returned a watch error")
	}
	id, err := signed(wire.WatchID)
	if err != nil {
		return err
	}
	compact, err := signed(wire.CompactRevision)
	if err != nil {
		return err
	}
	*w = WatchResponse{Header: wire.Header, WatchID: id, CompactRevision: compact, Created: wire.Created, Canceled: wire.Canceled, Events: wire.Events}
	return nil
}

// RangeEnd implements etcd_packer's "+1" prefix calculation. For an all-FF
// key the reference assigns a NUL-terminated empty string and omits range_end.
func RangeEnd(key, end string) []byte {
	if end != "+1" {
		return []byte(end)
	}
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] != 0xff {
			out := []byte(key[:i+1])
			out[i]++
			return out
		}
	}
	return nil
}

func PackKeyRange(key, end string) map[string]any {
	m := map[string]any{}
	if key != "" {
		m["key"] = []byte(key)
	}
	if upper := RangeEnd(key, end); len(upper) > 0 {
		m["range_end"] = upper
	}
	return m
}
