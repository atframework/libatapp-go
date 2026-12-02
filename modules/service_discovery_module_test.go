package modules

import (
	"testing"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

func TestSnapshotOwnershipAndTopologyRevision(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	defer m.Cleanup()
	a := &ClusterContext{id: 1}
	b := &ClusterContext{id: 2}
	m.primary = a
	apply := func(c *ClusterContext, dir string, snapshot bool, events ...etcdcli.WatchEvent) {
		index := uint64(1)
		if dir == "by_name" {
			index = 2
		}
		m.apply(watchFrame{streamID: index, source: c, dir: dir, data: etcdcli.WatchResponse{Snapshot: snapshot, Events: events}})
	}
	event := func(key, value string, rev int64) etcdcli.WatchEvent {
		return etcdcli.WatchEvent{KV: etcdcli.EtcdKeyValue{Key: []byte(key), Value: []byte(value), ModRevision: rev}}
	}
	count := 0
	var unsubscribe func()
	unsubscribe = m.AddOnNodeDiscoveryEvent(func(NodeEvent) { count++; unsubscribe() })
	apply(a, "by_id", true, event("/by_id/a-1", `{"id":1,"name":"a"}`, 10))
	if !m.HasDiscoverySnapshot() {
		t.Fatal("missing primary snapshot")
	}
	apply(b, "by_id", true, event("/by_id/b-2", `{"id":2,"name":"b"}`, 1))
	apply(b, "by_name", false, event("/by_name/a-1", `{"id":1,"name":"a","pid":9}`, 99))
	if m.nodes.GetNodeByID(1).GetContextAddr() != 1 {
		t.Fatal("external registry replaced primary node")
	}
	apply(a, "by_name", true)
	if m.nodes.GetNodeByID(1) == nil {
		t.Fatal("secondary snapshot purged index")
	}
	apply(a, "by_id", true)
	if m.nodes.GetNodeByID(1) != nil || m.nodes.GetNodeByID(2) == nil || count != 1 {
		t.Fatal("snapshot ownership")
	}
	ver := func(rev int64) etcdcli.EtcdDataVersion { return etcdcli.EtcdDataVersion{ModifyRevision: rev} }
	p := &pb.AtappTopologyInfo{Id: 3, Name: "c", UpstreamId: 1}
	m.applyTopology(1, etcdcli.WatchPut, p, ver(5))
	next := p.Clone()
	next.UpstreamId = 2
	m.applyTopology(1, etcdcli.WatchPut, next, ver(4))
	m.applyTopology(2, etcdcli.WatchPut, next, ver(9))
	if m.GetTopology(3).UpstreamId != 1 {
		t.Fatal("accepted stale or foreign topology")
	}
	m.applyTopology(1, etcdcli.WatchPut, next, ver(6))
	if m.GetTopology(3).UpstreamId != 2 {
		t.Fatal("missed newer topology")
	}
}
