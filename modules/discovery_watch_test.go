package modules

import (
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"slices"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
)

func TestNestedTickLeavesBatchToOuterTick(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	send, release := m.CreateDiscoveryWatcherCallbackListWrapper(nil)
	defer release()
	ctx := t.Context()
	var ids []uint64
	m.AddOnNodeDiscoveryEvent(func(event NodeEvent) {
		ids = append(ids, event.Node.GetDiscoveryInfo().GetId())
		if m.Tick(ctx) {
			t.Error("nested Tick consumed another frame")
		}
	})
	for _, key := range []string{"/by_id/test-2", "/by_id/test-3"} {
		send(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{KV: etcdcli.EtcdKeyValue{Key: []byte(key)}}}})
	}
	done := make(chan bool, 1)
	go func() { done <- m.Tick(ctx) }()
	select {
	case processed := <-done:
		defer m.Cleanup()
		if !processed || !slices.Equal(ids, []uint64{2, 3}) || m.Tick(ctx) {
			t.Fatalf("unexpected batch %v", ids)
		}
	case <-time.After(time.Second):
		t.Fatal("outer Tick blocked on a missing frame")
	}
}

func TestWatchCallbacksFollowAppliedEvents(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	defer m.Cleanup()
	c := m.GetClusterContext()
	var order []string
	m.AddOnLoadDiscoverySnapshot(func(*ServiceDiscoveryModule) { order = append(order, "before") })
	m.AddOnNodeDiscoveryEvent(func(NodeEvent) { order = append(order, "node") })
	m.AddOnDiscoverySnapshotLoaded(func(*ServiceDiscoveryModule) { order = append(order, "after") })
	c.AddDiscoveryWatcherByIDCallback(func(e DiscoveryWatchEvent) {
		if e.Module != m || e.Context != c || e.Version.ModifyRevision != 9 || e.Version.CreateRevision != 3 {
			t.Fatalf("wrong sender or version %v", e.Version)
		}
		if (m.nodes.GetNodeByID(17) == nil) != (e.Event.Type == etcdcli.WatchDelete) {
			t.Fatal("callback ran before cache update")
		}
		order = append(order, "watch")
	})
	event := etcdcli.WatchEvent{KV: etcdcli.EtcdKeyValue{Value: []byte(`{"id":17,"name":"peer"}`), ModRevision: 9}, PrevKV: etcdcli.EtcdKeyValue{CreateRevision: 3, Key: []byte("/by_id/17")}}
	send := func(snapshot bool) {
		m.apply(watchFrame{source: c, dir: "by_id", data: etcdcli.WatchResponse{Snapshot: snapshot, Events: []etcdcli.WatchEvent{event}}})
	}
	send(true)
	node := m.nodes.GetNodeByID(17)
	send(false)
	event.KV.Value = []byte(`{"id":17,"name":"peer","pid":9}`)
	send(false)
	if node != m.nodes.GetNodeByID(17) || node.GetDiscoveryInfo().GetPid() != 9 {
		t.Fatal("changed record invalidated node identity")
	}
	event.Type = etcdcli.WatchDelete
	event.KV.Value = nil
	send(false)
	if !slices.Equal(order, []string{"before", "node", "watch", "after", "watch", "node", "watch", "node", "watch"}) {
		t.Fatal(order)
	}
}

func TestCustomWatcherSnapshotHandover(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	defer m.Cleanup()
	first, releaseFirst := m.CreateDiscoveryWatcherCallbackListWrapper(nil)
	second, releaseSecond := m.CreateDiscoveryWatcherCallbackListWrapper(nil)
	defer releaseSecond()
	snapshots := 0
	m.AddOnLoadDiscoverySnapshot(func(m *ServiceDiscoveryModule) {
		snapshots++
		if !m.HasDiscoverySnapshot() {
			t.Fatal("snapshot flag missing inside callback")
		}
	})
	frame := etcdcli.WatchResponse{Snapshot: true}
	apply := func(receive func(etcdcli.WatchResponse)) { receive(frame); m.apply(<-m.inbox) }
	apply(second)
	apply(first)
	apply(second)
	if snapshots != 2 {
		t.Fatal(snapshots)
	}
	first(frame)
	releaseFirst()
	m.apply(<-m.inbox)
	apply(second)
	if snapshots != 3 {
		t.Fatal(snapshots)
	}
	releaseSecond()
	if m.HasDiscoverySnapshot() {
		t.Fatal("released watcher owns snapshot")
	}
}

func TestEtcdReloadKeepsActiveClusterAndWatchedPrefix(t *testing.T) {
	var m EtcdModule
	initial := &pb.AtappEtcd{Enable: true, Hosts: []string{"http://127.0.0.1:2379"}, Path: "/one"}
	if err := m.Init(initial); err != nil {
		t.Fatal(err)
	}
	defer m.Reset()
	cluster := m.GetEtcdCluster()
	if got := m.GetConfigurePath(); got != "/one/" {
		t.Fatal(got)
	}
	for _, disabled := range []*pb.AtappEtcd{{}, {Enable: true}} {
		if err := m.Reload(disabled); err != nil {
			t.Fatal(err)
		}
		if !m.IsEtcdEnabled() || m.GetEtcdCluster() != cluster || m.GetConfigure().GetPath() != "/one" {
			t.Fatal("active configuration lost on reload")
		}
	}
	next := initial.Clone()
	next.Path = "/two"
	if err := m.Reload(next); err != nil {
		t.Fatal(err)
	}
	if m.GetConfigure().GetPath() != "/two" || m.GetConfigurePath() != "/one/" {
		t.Fatal("reload moved the active prefix")
	}
}
