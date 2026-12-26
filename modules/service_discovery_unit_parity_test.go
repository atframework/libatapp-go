package modules

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (*moduleTestOwner) IsCurrentUpgradeMode() bool { return false }

func TestDiscoveryRegistrationAndWatchPaths(t *testing.T) {
	// Build the slots without starting a remote cluster.
	cfg := moduleTestEtcdConfig("", true, true)
	cfg.Hosts = nil
	m := NewServiceDiscoveryModule(newModuleTestOwner(cfg))
	defer m.Cleanup()
	require.NoError(t, m.Init(t.Context()))
	c := m.GetClusterContext()

	require.NoError(t, m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), c, false))

	actors := c.internalActors()
	want := []string{"/services/topology", "/services/by_id", "/services/by_name"}
	require.Len(t, actors, len(want))
	require.Len(t, c.watchers, len(want))
	for i, path := range want {
		require.NotNil(t, actors[i])
		require.NotNil(t, c.watchers[i])
		require.Equal(t, path, c.watchers[i].GetPath())
		require.Equal(t, path+"/module-owner-71", actors[i].GetPath())
	}
}

func TestGenerateEtcdPathAndDataVersionParity(t *testing.T) {
	// Plan §4.1: GenerateEtcdPath & watcher/node path helpers (4 boundary cases).
	require.Equal(t, "/", GenerateEtcdPath(""))
	require.Equal(t, "/atapp/", GenerateEtcdPath("/atapp"))
	require.Equal(t, "/atapp/", GenerateEtcdPath("/atapp/"))
	require.Equal(t, `C:\atapp\`, GenerateEtcdPath(`C:\atapp\`))
	require.Equal(t, "/atapp/by_id", GetDiscoveryByIDWatcherPath(GenerateEtcdPath("/atapp")))
	require.Equal(t, "/atapp/by_name", GetDiscoveryByNameWatcherPath(GenerateEtcdPath("/atapp/")))
	require.Equal(t, "/atapp/topology", GetTopologyWatcherPath(GenerateEtcdPath("/atapp")))

	// Plan §4.1: EtcdDataVersion monotonic (upgrade=true) & overwrite (upgrade=false) rules.
	var v etcdcli.EtcdDataVersion
	v.Update(etcdcli.EtcdDataVersion{CreateRevision: 10, ModifyRevision: 12, Version: 1}, false)
	require.Equal(t, int64(12), v.ModifyRevision)

	// Older revision with upgrade=true is ignored (monotonic).
	v.Update(etcdcli.EtcdDataVersion{CreateRevision: 10, ModifyRevision: 11, Version: 1}, true)
	require.Equal(t, int64(12), v.ModifyRevision)
	require.Equal(t, int64(1), v.Version)

	// Newer revision with upgrade=true advances.
	v.Update(etcdcli.EtcdDataVersion{CreateRevision: 10, ModifyRevision: 15, Version: 2}, true)
	require.Equal(t, int64(15), v.ModifyRevision)
	require.Equal(t, int64(2), v.Version)

	// upgrade=false forces unconditional overwrite even to an older revision.
	v.Update(etcdcli.EtcdDataVersion{CreateRevision: 8, ModifyRevision: 9, Version: 1}, false)
	require.Equal(t, int64(9), v.ModifyRevision)
}

func TestConsistentHashNodeHashTypedHelpers(t *testing.T) {
	var set etcdcli.EtcdDiscoverySet
	for i := uint64(1); i <= 3; i++ {
		n := etcdcli.NewEtcdDiscoveryNode()
		n.CopyFrom(&pb.AtappDiscovery{Id: i, Name: "svc-" + string(rune('0'+i))}, etcdcli.EtcdDataVersion{ModifyRevision: int64(i)}, 1)
		set.AddNode(n)
	}

	hU64 := set.GetNodeHashByConsistentHashUint64(123456, nil)
	require.NotNil(t, hU64.Node)
	require.Equal(t, set.GetNodeByConsistentHashUint64(123456, nil), hU64.Node)

	hI64 := set.GetNodeHashByConsistentHashInt64(-98765, nil)
	require.NotNil(t, hI64.Node)
	require.Equal(t, set.GetNodeByConsistentHashInt64(-98765, nil), hI64.Node)

	hStr := set.GetNodeHashByConsistentHashString("player-session-key", nil)
	require.NotNil(t, hStr.Node)
	require.Equal(t, set.GetNodeByConsistentHashString("player-session-key", nil), hStr.Node)
}

func TestEtcdClusterLeaseCeilingTTLAndDelete404Success(t *testing.T) {
	var grantedTTL atomic.Int64
	var deleteCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			var req struct{ TTL int64 }
			_ = json.NewDecoder(r.Body).Decode(&req)
			grantedTTL.Store(req.TTL)
			_, _ = io.WriteString(w, `{"ID":"777","TTL":"2"}`)
		case "/v3/kv/put":
			_, _ = io.WriteString(w, `{"header":{"revision":1}}`)
		case "/v3/kv/range":
			_, _ = io.WriteString(w, `{"header":{"revision":1}}`)
		case "/v3/kv/deleterange":
			deleteCalls.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"not found"}`)
		case "/v3/kv/lease/revoke":
			_, _ = io.WriteString(w, `{}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer srv.Close()

	// 1500ms keepalive timeout must ceiling to TTL=2s rather than truncating to 1s.
	c, err := etcdcli.NewEtcdCluster(&pb.AtappEtcd{
		Hosts:   []string{srv.URL, srv.URL},
		Cluster: &pb.AtappEtcdCluster{AutoUpdate: false},
		Keepalive: &pb.AtappEtcdKeepalive{
			Timeout:       durationpb.New(1500 * time.Millisecond),
			Ttl:           durationpb.New(500 * time.Millisecond),
			RetryInterval: durationpb.New(100 * time.Millisecond),
		},
	}, srv.Client())
	require.NoError(t, err)
	defer func() { <-c.Close(false) }()

	actor := etcdcli.NewEtcdKeepalive(c, "/atapp/by_id/node-1")
	actor.SetValue(`{"id":1}`)
	require.True(t, c.AddKeepalive(actor))

	require.Eventually(t, func() bool {
		c.Tick()
		return grantedTTL.Load() == 2 && c.GetLease() == 777
	}, 2*time.Second, 10*time.Millisecond)

	// Removing keepalive schedules deleterange; HTTP 404 must be treated as already deleted (1 attempt, no 8 retries).
	require.True(t, c.RemoveKeepalive(actor))
	require.Eventually(t, func() bool {
		c.Tick()
		return deleteCalls.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	c.Tick()
	require.Equal(t, int32(1), deleteCalls.Load())
}

func TestServiceDiscoveryInitWatchersAndKeepalivesHelpers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"88","TTL":"5"}`)
		case "/v3/kv/put":
			_, _ = io.WriteString(w, `{"header":{"revision":2}}`)
		case "/v3/kv/range":
			_, _ = io.WriteString(w, `{"header":{"revision":2}}`)
		case "/v3/watch":
			_, _ = io.WriteString(w, `{"result":{"header":{"revision":2},"created":true}}`)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer srv.Close()

	owner := newModuleTestOwner(&pb.AtappEtcd{
		Enable:  true,
		Path:    "/helper-test/",
		Hosts:   []string{srv.URL},
		Cluster: &pb.AtappEtcdCluster{AutoUpdate: false},
		Keepalive: &pb.AtappEtcdKeepalive{
			Enabled: false,
		},
		Watcher: &pb.AtappEtcdWatcher{
			Enabled: false,
		},
	})
	m := NewServiceDiscoveryModule(owner)
	require.NoError(t, m.Reload())
	require.NoError(t, m.Init(context.Background()))
	defer m.Cleanup()

	ctx := m.GetClusterContext()
	require.NotNil(t, ctx)

	unsubID, err := m.AddDiscoveryWatcherByIDCallback(ctx, func(DiscoveryWatchEvent) {})
	require.NoError(t, err)
	defer unsubID()

	unsubName, err := m.AddDiscoveryWatcherByNameCallback(ctx, func(DiscoveryWatchEvent) {})
	require.NoError(t, err)
	defer unsubName()

	unsubTopo, err := m.AddTopologyWatcherCallback(ctx, func(TopologyWatchEvent) {})
	require.NoError(t, err)
	defer unsubTopo()

	kTopo, err := m.InitTopologyKeepalive(ctx, "")
	require.NoError(t, err)
	require.NotNil(t, kTopo)

	kID, err := m.InitDiscoveryKeepaliveByID(ctx, "")
	require.NoError(t, err)
	require.NotNil(t, kID)

	kName, err := m.InitDiscoveryKeepaliveByName(ctx, "")
	require.NoError(t, err)
	require.NotNil(t, kName)
}
