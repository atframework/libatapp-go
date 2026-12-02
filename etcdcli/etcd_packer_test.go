package etcdcli

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func TestPackerValues(t *testing.T) {
	obj, err := ParseObject([]byte(`{"object":{},"array":[],"bool":true,"v":"42","double":1.23456789}`))
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"object": "[object object]", "array": "[object array]", "bool": "true", "v": "42", "double": "1.23457"} {
		if got, ok := UnpackString(obj, key); !ok || got != want {
			t.Fatalf("%s = %s", key, got)
		}
	}
	if UnpackInt64(obj, "v") != 42 || !UnpackBool(obj, "v") || UnpackBool(obj, "missing") {
		t.Fatal("numeric conversion")
	}
	PackBase64(obj, "k", []byte{0, 255})
	if k, ok := UnpackBase64(obj, "k"); !ok || !slices.Equal(k, []byte{0, 255}) {
		t.Fatal(k)
	}
	var h EtcdResponseHeader
	if err = json.Unmarshal([]byte(`{"cluster_id":"18446744073709551615","revision":{},"raft_term":2}`), &h); err != nil || h.ClusterID != ^uint64(0) || h.Revision != 0 || h.RaftTerm != 2 {
		t.Fatal(h, err)
	}
}
func FuzzWatchAndKeyRange(f *testing.F) {
	f.Add([]byte(`{"result":{"header":{"revision":"123"},"events":[{"kv":{"key":"AP8="}}]}}`))
	f.Add([]byte{255, 255})
	f.Fuzz(func(t *testing.T, b []byte) {
		var kv EtcdKeyValue
		_ = json.Unmarshal(b, &kv)
		var frame WatchResponse
		_ = json.Unmarshal(b, &frame)
		upper := RangeEnd(string(b), "+1")
		if len(upper) > 0 && bytes.Compare(b, upper) >= 0 {
			t.Fatalf("invalid upper bound %x", upper)
		}
	})
}

func TestNodeDataAndRetryRegistration(t *testing.T) {
	node := NewEtcdDiscoveryNode()
	node.SetPrivateDataI64(-1)
	if node.GetPrivateDataU64() != ^uint64(0) {
		t.Fatal("private data")
	}
	called := 0
	node.SetOnDestroy(func(n *EtcdDiscoveryNode) {
		called++
		if n != node {
			t.Fatal("wrong node")
		}
	})
	node.Close()
	node.Close()
	if called != 1 {
		t.Fatal(called)
	}
	c, _ := NewEtcdCluster(nil, nil)
	defer func() { <-c.Close(false) }()
	a := NewEtcdKeepalive(c, "/key")
	if !c.AddKeepalive(a) || !c.AddRetryKeepalive(a) || c.AddRetryKeepalive(a) || !c.RemoveKeepalive(a) || c.RemoveKeepalive(a) {
		t.Fatal("retry actor membership")
	}
	w := NewEtcdWatcher(c, "/key")
	w.SetConfRequestTimeoutMin(2)
	w.SetConfRetryIntervalSec(3)
	if w.GetConfRequestTimeout() != 2*time.Minute || w.GetConfRetryInterval() != 3*time.Second {
		t.Fatal(w.GetOptions())
	}
}
