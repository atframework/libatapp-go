package modules

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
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
	if m.GetTopology(3).GetUpstreamId() != 1 {
		t.Fatal("accepted stale or foreign topology")
	}
	old := m.GetTopology(3)
	m.applyTopology(1, etcdcli.WatchPut, next, ver(6))
	if old.GetUpstreamId() != 1 {
		t.Fatal("topology update changed an earlier view")
	}
	if allocs := testing.AllocsPerRun(100, func() { m.GetTopology(3) }); allocs != 0 {
		t.Fatalf("topology lookup allocated %v times", allocs)
	}
	if m.GetTopology(3).GetUpstreamId() != 2 {
		t.Fatal("missed newer topology")
	}
}

type moduleTestOwner struct {
	types.AppImpl
	config             *types.AppConfig
	discovery          *pb.AtappDiscovery
	topology           *pb.AtappTopologyInfo
	packDiscoveryCalls int
}

func newModuleTestOwner(etcd *pb.AtappEtcd) *moduleTestOwner {
	return &moduleTestOwner{
		config:    &types.AppConfig{ConfigPb: &pb.AtappConfigure{Etcd: etcd}},
		discovery: &pb.AtappDiscovery{Id: 71, Name: "module-owner", Pid: 123},
		topology:  &pb.AtappTopologyInfo{Id: 71, Name: "module-owner"},
	}
}

func (o *moduleTestOwner) GetConfig() *types.AppConfig { return o.config }
func (o *moduleTestOwner) GetId() uint64               { return o.discovery.GetId() }
func (o *moduleTestOwner) GetAppName() string          { return o.discovery.GetName() }
func (o *moduleTestOwner) PackDiscovery() pb.Readonly_AtappDiscovery {
	o.packDiscoveryCalls++
	return o.discovery.ToReadonly()
}
func (o *moduleTestOwner) PackTopology() pb.Readonly_AtappTopologyInfo {
	return o.topology.ToReadonly()
}

func moduleTestEtcdConfig(host string, keepalive, watcher bool) *pb.AtappEtcd {
	return &pb.AtappEtcd{
		Enable:    true,
		Hosts:     []string{host},
		Path:      "/services",
		Keepalive: &pb.AtappEtcdKeepalive{Enabled: keepalive},
		Watcher:   &pb.AtappEtcdWatcher{Enabled: watcher},
		Cluster:   &pb.AtappEtcdCluster{},
	}
}

func TestSeparatedDiscoveryDeleteRequiresSourceAndPrefersName(t *testing.T) {
	tests := []struct {
		name                   string
		origin, idCtx, nameCtx uint64
		wantDelete             bool
	}{
		{name: "both external", origin: 1, idCtx: 2, nameCtx: 3},
		{name: "id source matches", origin: 2, idCtx: 2, nameCtx: 3, wantDelete: true},
		{name: "name source matches", origin: 3, idCtx: 2, nameCtx: 3, wantDelete: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewServiceDiscoveryModule(nil)
			defer m.Cleanup()
			version := etcdcli.EtcdDataVersion{CreateRevision: 2, ModifyRevision: 8}
			byID := etcdcli.NewEtcdDiscoveryNode()
			byID.CopyFrom(&pb.AtappDiscovery{Id: 1, Name: "one"}, version, tt.idCtx)
			byName := etcdcli.NewEtcdDiscoveryNode()
			byName.CopyFrom(&pb.AtappDiscovery{Id: 2, Name: "two"}, version, tt.nameCtx)
			m.nodes.AddNode(byID)
			m.nodes.AddNode(byName)
			var notified []*etcdcli.EtcdDiscoveryNode
			m.AddOnNodeDiscoveryEvent(func(e NodeEvent) {
				if e.Type == etcdcli.WatchDelete {
					notified = append(notified, e.Node)
				}
			})

			m.applyNode(tt.origin, etcdcli.WatchDelete, &pb.AtappDiscovery{Id: 1, Name: "two"},
				etcdcli.EtcdDataVersion{ModifyRevision: 9}, byID, byName)

			if !tt.wantDelete {
				if m.nodes.GetNodeByID(1) != byID || m.nodes.GetNodeByName("two") != byName || len(notified) != 0 {
					t.Fatal("DELETE from an external context changed the cache")
				}
				return
			}
			if m.nodes.GetNodeByID(1) != nil || m.nodes.GetNodeByID(2) != nil {
				t.Fatal("matching separated DELETE did not remove both cache nodes")
			}
			if len(notified) != 1 || notified[0] != byName {
				t.Fatalf("DELETE notification did not prefer byName: %v", notified)
			}
		})
	}
}

func TestDiscoveryReusesWatchersAndRegistrations(t *testing.T) {
	cfg := moduleTestEtcdConfig("", true, true)
	cfg.Hosts = nil
	m := NewServiceDiscoveryModule(newModuleTestOwner(cfg))
	defer m.Cleanup()
	if err := m.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	c := m.GetClusterContext()
	if err := m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), c, false); err != nil {
		t.Fatal(err)
	}
	watchers, actors := c.watchers, c.internalActors()
	if err := m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), c, false); err != nil {
		t.Fatal(err)
	}
	if c.watchers != watchers || c.internalActors() != actors {
		t.Fatal("repeated initialization replaced registered watchers or actors")
	}
	if _, err := m.InitTopologyKeepalive(c, ""); err != nil || actors[0].GetValue() == "" {
		t.Fatal("empty value cleared an existing topology registration", err)
	}
}

func TestDiscoveryAndTopologyRefreshIndependently(t *testing.T) {
	cfg := moduleTestEtcdConfig("", true, false)
	cfg.Hosts = nil
	owner := newModuleTestOwner(cfg)
	m := NewServiceDiscoveryModule(owner)
	defer m.Cleanup()
	if err := m.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	c := m.GetClusterContext()
	if err := m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), c, false); err != nil {
		t.Fatal(err)
	}
	actors := c.internalActors()
	topology, discovery := actors[0].GetValue(), actors[1].GetValue()
	owner.discovery.Pid++
	owner.topology.UpstreamId++
	m.SetMaybeUpdateKeepaliveTopologyValue()
	m.Tick(t.Context())
	if actors[0].GetValue() == topology || actors[1].GetValue() != discovery || owner.packDiscoveryCalls != 1 {
		t.Fatal("topology update repacked or changed discovery data")
	}
	topology = actors[0].GetValue()
	owner.topology.UpstreamId++
	m.nextTick = time.Time{}
	m.SetMaybeUpdateKeepaliveDiscoveryValue()
	m.Tick(t.Context())
	if actors[0].GetValue() != topology || actors[1].GetValue() == discovery || actors[2].GetValue() != actors[1].GetValue() {
		t.Fatal("discovery update changed topology or missed a discovery index")
	}
	discovery = actors[1].GetValue()
	owner.discovery.Pid++
	owner.topology.UpstreamId--
	owner.topology.Pid++
	m.nextTick = time.Time{}
	m.SetMaybeUpdateKeepaliveDiscoveryArea()
	m.SetMaybeUpdateKeepaliveDiscoveryMetadata()
	m.SetMaybeUpdateKeepaliveTopologyValue()
	m.Tick(t.Context())
	if actors[0].GetValue() != topology || actors[1].GetValue() != discovery {
		t.Fatal("unchanged topology, area and metadata published an unrelated PID change")
	}
	owner.discovery.Area = &pb.AtappArea{Region: "cn"}
	m.nextTick = time.Time{}
	m.SetMaybeUpdateKeepaliveDiscoveryArea()
	m.Tick(t.Context())
	if actors[1].GetValue() == discovery {
		t.Fatal("changed area did not publish discovery data")
	}
}

func TestTopologyEventUsesWatchVersion(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	defer m.Cleanup()
	c := m.GetClusterContext()
	m.applyTopology(c.id, etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: 7}, etcdcli.EtcdDataVersion{CreateRevision: 3, ModifyRevision: 4})
	var got TopologyEvent
	m.AddOnTopologyInfoEvent(func(e TopologyEvent) { got = e })
	next := etcdcli.EtcdDataVersion{ModifyRevision: 5}
	m.applyTopology(c.id, etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: 7, UpstreamId: 2}, next)
	stored := m.GetTopologyInfoSet()[7].Version
	if got.Version != next || stored.CreateRevision != 3 || stored.ModifyRevision != 5 {
		t.Fatalf("event version %+v, stored version %+v", got.Version, stored)
	}
}

func TestTopologySnapshotDeleteKeepsStoredVersion(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	defer m.Cleanup()
	c := m.GetClusterContext()
	version := etcdcli.EtcdDataVersion{CreateRevision: 3, ModifyRevision: 9, Version: 4}
	m.applyTopology(c.id, etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: 7, Name: "old", UpstreamId: 5}, version)
	var events []TopologyEvent
	m.AddOnTopologyInfoEvent(func(e TopologyEvent) { events = append(events, e) })

	m.apply(watchFrame{source: c, dir: "topology", streamID: 1, data: etcdcli.WatchResponse{Snapshot: true}})

	if !m.GetTopology(7).IsNil() || len(events) != 1 || events[0].Type != etcdcli.WatchDelete {
		t.Fatalf("snapshot did not delete the stale topology: %+v", events)
	}
	if events[0].Version != version || events[0].Info.GetName() != "old" || events[0].Info.GetUpstreamId() != 5 {
		t.Fatalf("snapshot DELETE lost stored topology state: %+v", events[0])
	}
}

func TestDiscoveryConfigureUsesCurrentOwnerConfiguration(t *testing.T) {
	owner := newModuleTestOwner(moduleTestEtcdConfig("http://127.0.0.1:2379", false, false))
	m := NewServiceDiscoveryModule(owner)
	defer m.Cleanup()
	m.primary.config = owner.config.ConfigPb.GetEtcd().Clone()
	m.primary.config.Path = "/cached"
	owner.config.ConfigPb.Etcd.Path = "/current"

	got := m.GetConfigure()
	if got.GetPath() != "/current" {
		t.Fatalf("GetConfigure returned cached path %q", got.GetPath())
	}
	got.Path = "/mutated"
	if owner.config.ConfigPb.GetEtcd().GetPath() != "/current" {
		t.Fatal("GetConfigure exposed owner configuration for mutation")
	}
}

func TestStartContextRejectsNilResourcesAndRetries(t *testing.T) {
	for _, tt := range []struct {
		name               string
		keepalive, watcher bool
	}{
		{name: "nil actor", keepalive: true},
		{name: "nil watcher", watcher: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := moduleTestEtcdConfig("http://127.0.0.1:2379", tt.keepalive, tt.watcher)
			m := NewServiceDiscoveryModule(newModuleTestOwner(cfg))
			defer m.Cleanup()
			c := m.GetClusterContext()
			if err := c.Init(cfg); err != nil {
				t.Fatal(err)
			}
			oldActor := c.AddKeepaliveActor("old", "/old-actor")
			oldWatcher := c.AddWatcher("/old-watcher", "+1", nil)
			released := 0
			c.actors[2], c.watchers[2] = oldActor, oldWatcher
			c.releaseWatch[2] = func() { released++ }
			cluster := c.GetEtcdCluster()
			<-cluster.Close(false)

			if err := m.InitServiceDiscoveryKeepalivesWatchers(context.Background(), c, false); err == nil {
				t.Fatal("startContext accepted a nil internal resource")
			}
			if c.started || released != 1 {
				t.Fatalf("failed start was not reset: started=%v releases=%d", c.started, released)
			}
			for i := range c.actors {
				if c.actors[i] != nil || c.watchers[i] != nil || c.releaseWatch[i] != nil {
					t.Fatalf("failed start retained resource slot %d", i)
				}
			}

			c.Reset()
			if err := c.Init(cfg); err != nil {
				t.Fatal(err)
			}
			if err := m.InitServiceDiscoveryKeepalivesWatchers(context.Background(), c, false); err != nil {
				t.Fatalf("retry after cleanup failed: %v", err)
			}
			if !c.started {
				t.Fatal("successful retry did not mark the context started")
			}
			actors, watchers := c.internalActors(), c.watchers
			for i := range actors {
				if (actors[i] != nil) != tt.keepalive || (watchers[i] != nil) != tt.watcher {
					t.Fatalf("retry created unexpected resources in slot %d", i)
				}
			}

			m.ResetContextInternalWatchersAndKeepalives()
			for i, actor := range actors {
				if actor != nil && c.GetEtcdCluster().RemoveKeepalive(actor) {
					t.Fatalf("reset left actor %d registered", i)
				}
				if watcher := watchers[i]; watcher != nil && c.GetEtcdCluster().RemoveWatcher(watcher) {
					t.Fatalf("reset left watcher %d registered", i)
				}
			}
		})
	}
}

func TestWaitForKeepalivesRejectsNilActor(t *testing.T) {
	var m EtcdModule
	if err := m.Init(moduleTestEtcdConfig("http://127.0.0.1:1", true, false)); err != nil {
		t.Fatal(err)
	}
	defer m.Reset()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if m.CheckKeepaliveActorStartSuccess(ctx, nil) {
		t.Fatal("nil keepalive actor was treated as started")
	}
}

func TestAddKeepaliveActorPacksEmptyValue(t *testing.T) {
	owner := newModuleTestOwner(nil)
	expected, err := encodeRecord(owner.discovery.AsReadonly())
	if err != nil {
		t.Fatal(err)
	}
	puts := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = w.Write([]byte(`{"ID":"4321","TTL":"31"}`))
		case "/v3/kv/range":
			_ = json.NewEncoder(w).Encode(map[string]any{"kvs": []map[string]string{{
				"key":   base64.StdEncoding.EncodeToString([]byte("/custom")),
				"value": base64.StdEncoding.EncodeToString([]byte(expected)),
			}}})
		case "/v3/kv/put":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			puts <- body
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer server.Close()
	cfg := moduleTestEtcdConfig(server.URL, true, false)
	owner.config.ConfigPb.Etcd = cfg
	m := NewServiceDiscoveryModule(owner)
	defer m.Cleanup()
	if err := m.GetClusterContext().Init(cfg); err != nil {
		t.Fatal(err)
	}

	actor := m.AddKeepaliveActor("", "/custom")
	if actor == nil || actor.GetValue() != expected || owner.packDiscoveryCalls != 1 {
		t.Fatalf("empty value was not packed: actor=%v calls=%d", actor, owner.packDiscoveryCalls)
	}
	explicit := m.AddKeepaliveActor("explicit", "/explicit")
	if explicit == nil || explicit.GetValue() != "explicit" || owner.packDiscoveryCalls != 1 {
		t.Fatal("explicit keepalive value was unexpectedly replaced")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		m.GetRawEtcdCtx().Tick()
		checked, passed, _, _ := actor.CheckStatus()
		if checked {
			if !passed {
				t.Fatal("keepalive checker did not use the generated discovery record")
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("keepalive check did not complete")
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case body := <-puts:
		value, err := base64.StdEncoding.DecodeString(body["value"].(string))
		if err != nil || string(value) != expected {
			t.Fatalf("submitted value %q, error %v", value, err)
		}
	case <-ctx.Done():
		t.Fatal("generated keepalive value was not submitted")
	}
}

func TestStopResetsActorsAndSnapshotsBeforeCloseCompletes(t *testing.T) {
	m := NewServiceDiscoveryModule(nil)
	primary := m.GetClusterContext()
	external := &ClusterContext{id: 2}
	m.contexts = []*ClusterContext{primary, external}
	primary.started, external.started = true, true
	primary.snapshots[0] = map[uint64]struct{}{1: {}}
	external.snapshots[1] = map[uint64]struct{}{2: {}}
	pending := make(chan struct{})
	m.stopped = []<-chan struct{}{pending}

	done, err := m.Stop()
	if err != nil || done {
		t.Fatalf("Stop() = %v, %v with pending close", done, err)
	}
	for _, c := range m.contexts {
		c.mu.RLock()
		started, discovery, topology := c.started, len(c.snapshots[0]), len(c.snapshots[1])
		c.mu.RUnlock()
		if started || discovery != 0 || topology != 0 {
			t.Fatalf("context %d retained running state: started=%v snapshots=%d/%d", c.id, started, discovery, topology)
		}
	}
	m.apply(watchFrame{source: primary, dir: "by_id", streamID: 9, data: etcdcli.WatchResponse{Snapshot: true}})
	if m.HasDiscoverySnapshot() {
		t.Fatal("queued frame restored snapshot state after Stop")
	}
	close(pending)
	if done, err = m.Stop(); err != nil || !done {
		t.Fatalf("Stop() after close = %v, %v", done, err)
	}
}
