package libatapp

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	bt "github.com/atframework/libatbus-go/types"
	"github.com/stretchr/testify/require"
)

type e2eNodeOpts struct {
	id                   uint64
	name                 string
	proxy                string
	allowDirect          bool
	requireSameUpstream  bool
	inheritedLabels      []string
	metadataLabels       map[string]string
	messageTimeout       string
	endpointGCTimeout    string
	lostTopologyTimeout  string
	reconnectStart       string
	reconnectMax         string
	reconnectMaxTryTimes uint32
}

func startE2EApp(t *testing.T, dir string, opts e2eNodeOpts) *AppInstance {
	t.Helper()
	if opts.messageTimeout == "" {
		opts.messageTimeout = "5s"
	}
	if opts.endpointGCTimeout == "" {
		opts.endpointGCTimeout = "60s"
	}
	if opts.lostTopologyTimeout == "" {
		opts.lostTopologyTimeout = "120s"
	}
	if opts.reconnectStart == "" {
		opts.reconnectStart = "2s"
	}
	if opts.reconnectMax == "" {
		opts.reconnectMax = "8s"
	}
	if opts.reconnectMaxTryTimes == 0 {
		opts.reconnectMaxTryTimes = 3
	}
	listen := "ipv4://" + freeLoopback(t)
	var extra string
	if len(opts.metadataLabels) > 0 {
		extra += "  metadata:\n    labels:\n"
		for k, v := range opts.metadataLabels {
			extra += fmt.Sprintf("      %s: '%s'\n", k, v)
		}
	}
	var busExtra string
	if opts.proxy != "" {
		busExtra += fmt.Sprintf("    proxy: '%s'\n    retry_interval: 50ms\n", opts.proxy)
	}
	if len(opts.inheritedLabels) > 0 {
		busExtra += "    inherited_labels:\n"
		for _, k := range opts.inheritedLabels {
			busExtra += fmt.Sprintf("      - '%s'\n", k)
		}
	}
	yaml := fmt.Sprintf(`atapp:
  id: '%d'
  name: '%s'
  timer:
    tick_interval: 5ms
    stop_timeout: 500ms
    stop_interval: 10ms
    message_timeout: %s
    endpoint_gc_timeout: %s
%s  bus:
    listen: ['%s']
    message_size: 64KB
    receive_buffer_size: 1MB
    send_buffer_size: 512KB
    lost_topology_timeout: %s
    reconnect_start_interval: %s
    reconnect_max_interval: %s
    reconnect_max_try_times: %d
%s    topology:
      rule:
        allow_direct_connection: %v
        require_same_upstream: %v
`, opts.id, opts.name, opts.messageTimeout, opts.endpointGCTimeout, extra, listen,
		opts.lostTopologyTimeout, opts.reconnectStart, opts.reconnectMax, opts.reconnectMaxTryTimes,
		busExtra, opts.allowDirect, opts.requireSameUpstream)

	cfgPath := filepath.Join(dir, fmt.Sprintf("%s-%d.yaml", opts.name, opts.id))
	require.NoError(t, os.WriteFile(cfgPath, []byte(yaml), 0o600))

	app := CreateAppInstance()
	require.NoError(t, app.Init([]string{"-c", cfgPath, "start"}))
	t.Cleanup(func() {
		if app.IsInited() {
			app.SetSysNow(time.Now())
			_ = app.Stop()
			deadline := time.Now().Add(2 * time.Second)
			for app.IsInited() && time.Now().Before(deadline) {
				_ = app.Tick()
				time.Sleep(5 * time.Millisecond)
			}
		}
	})
	return app
}

func pumpE2EApps(t *testing.T, timeout time.Duration, cond func() bool, apps ...*AppInstance) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out pumping apps for condition")
		}
		for _, a := range apps {
			_, err := a.RunNoblock(16)
			require.NoError(t, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func makeNodeDiscovery(app *AppInstance, rev int64) *etcdcli.EtcdDiscoveryNode {
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(app.PackDiscovery().ToMessage(), etcdcli.EtcdDataVersion{CreateRevision: 1, ModifyRevision: rev, Version: rev}, 1)
	return n
}

func TestE2EGatewayUsesUpdatedMetadata(t *testing.T) {
	dir := t.TempDir()
	a := startE2EApp(t, dir, e2eNodeOpts{id: 712, name: "left", allowDirect: true, metadataLabels: map[string]string{"team": "before"}})
	b := startE2EApp(t, dir, e2eNodeOpts{id: 713, name: "right", allowDirect: true})
	defer stopLifecycleRegressionApp(t, a)
	defer stopLifecycleRegressionApp(t, b)
	a.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["team"] = "after" })
	d := b.PackDiscovery().ToMessage()
	d.Gateways = []*pb.AtappGateway{{Address: d.Listen[0], MatchLabels: map[string]string{"team": "after"}}}
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(d, etcdcli.EtcdDataVersion{ModifyRevision: 1}, 1)
	for _, x := range []*AppInstance{a, b} {
		x.GetGlobalDiscovery().AddNode(n)
		x.GetGlobalDiscovery().AddNode(makeNodeDiscovery(a, 1))
		x.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, a.PackTopology().ToMessage())
		x.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, b.PackTopology().ToMessage())
	}
	var received atomic.Bool
	b.SetEvtOnForwardRequest(func(_ *AppInstance, _ AppMessageSender, msg Message) int32 {
		received.Store(string(msg.Data) == "from-left")
		return 0
	})
	require.True(t, a.MatchGateway(d.Gateways[0].AsReadonly()))
	require.NoError(t, a.SendMessage(b.GetId(), 13, []byte("from-left")))
	require.True(t, a.GetEndpointByID(b.GetId()).HasConnectionHandle())
	pumpE2EApps(t, 4*time.Second, received.Load, a, b)
}

// Covers C++ Test Group A (atapp_direct_connect_test):
// direct connect, loopback self-send, typed callbacks, and Endpoint.UpdateDiscovery + inherited_labels reload.
func TestE2EDirectConnectTypedCallbacksAndDiscoveryReload(t *testing.T) {
	dir := t.TempDir()
	node1 := startE2EApp(t, dir, e2eNodeOpts{
		id:              0x101,
		name:            "direct-1",
		allowDirect:     true,
		inheritedLabels: []string{"region"},
		metadataLabels:  map[string]string{"region": "east", "role": "gate"},
	})
	node2 := startE2EApp(t, dir, e2eNodeOpts{
		id:              0x102,
		name:            "direct-2",
		allowDirect:     true,
		inheritedLabels: []string{"region"},
		metadataLabels:  map[string]string{"region": "west", "role": "logic"},
	})

	d1 := makeNodeDiscovery(node1, 1)
	d2 := makeNodeDiscovery(node2, 1)
	for _, a := range []*AppInstance{node1, node2} {
		a.GetGlobalDiscovery().AddNode(d1)
		a.GetGlobalDiscovery().AddNode(d2)
		a.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, node1.PackTopology().ToMessage())
		a.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, node2.PackTopology().ToMessage())
	}

	var connectedPeers atomic.Int32
	node1.SetEvtOnAppConnected(func(_ *AppInstance, ep bt.Endpoint, status int32) int32 {
		if ep != nil && status == 0 {
			connectedPeers.Add(1)
		}
		return 0
	})

	type recvRecord struct {
		sender AppMessageSender
		data   string
	}
	var mu sync.Mutex
	var n1Recv, n2Recv []recvRecord
	node1.SetEvtOnForwardRequest(func(_ *AppInstance, s AppMessageSender, m Message) int32 {
		mu.Lock()
		n1Recv = append(n1Recv, recvRecord{sender: s, data: string(m.Data)})
		mu.Unlock()
		return 0
	})
	node2.SetEvtOnForwardRequest(func(_ *AppInstance, s AppMessageSender, m Message) int32 {
		mu.Lock()
		n2Recv = append(n2Recv, recvRecord{sender: s, data: string(m.Data)})
		mu.Unlock()
		return 0
	})

	// Send by ID and by Name to peer, plus loopback self-send by Name.
	require.NoError(t, node1.SendMessage(node2.GetId(), 11, []byte("hello-by-id")))
	require.NoError(t, node1.SendMessageByName(node2.GetAppName(), 12, []byte("hello-by-name")))
	require.NoError(t, node1.SendMessageByName(node1.GetAppName(), 13, []byte("hello-self")))

	pumpE2EApps(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(n2Recv) == 2 && len(n1Recv) == 1 && connectedPeers.Load() >= 1
	}, node1, node2)

	mu.Lock()
	require.Equal(t, "hello-by-id", n2Recv[0].data)
	require.Equal(t, node1.GetId(), n2Recv[0].sender.ID)
	require.Equal(t, node1.GetId(), n2Recv[0].sender.DirectSourceID)
	require.Equal(t, "hello-by-name", n2Recv[1].data)
	require.Equal(t, "hello-self", n1Recv[0].data)
	require.Equal(t, node1.GetId(), n1Recv[0].sender.ID)
	mu.Unlock()

	// Verify Endpoint.UpdateDiscovery synced region="west" onto node1's bus endpoint for node2,
	// and changing node1's bus.inherited_labels via Reload() + MutableEndpoint updates it to role="logic".
	busEp := node1.GetBusNode().GetEndpoint(bt.BusIdType(node2.GetId()))
	require.NotNil(t, busEp)
	require.Equal(t, map[string]string{"region": "west"}, busEp.GetLabels())

	// Rewrite node1 config with inherited_labels: [role] and Reload().
	rawCfg, err := os.ReadFile(node1.GetConfigFile())
	require.NoError(t, err)
	updatedCfg := slices.Clone(rawCfg)
	require.NoError(t, os.WriteFile(node1.GetConfigFile(), []byte(string(updatedCfg)+"\n"), 0o600))
	// Replace "- 'region'" with "- 'role'".
	content := string(rawCfg)
	require.Contains(t, content, "- 'region'")
	require.NoError(t, os.WriteFile(node1.GetConfigFile(), []byte(replaceOnce(content, "- 'region'", "- 'role'")), 0o600))
	require.NoError(t, node1.Reload())

	// MutableEndpoint calls Endpoint.UpdateDiscovery(d2): even with the same d2 version,
	// inheritedLabelsHash changed, so Endpoint.UpdateDiscovery refreshes busEp labels!
	require.NotNil(t, node1.MutableEndpoint(d2))
	require.Equal(t, map[string]string{"role": "logic"}, busEp.GetLabels())
}

func replaceOnce(s, old, newVal string) string {
	for i := 0; i+len(old) <= len(s); i++ {
		if s[i:i+len(old)] == old {
			return s[:i] + newVal + s[i+len(old):]
		}
	}
	return s
}

// Covers C++ Test Groups B, C, F (atapp_downstream_send_test, atapp_upstream_forward_test, atapp_error_recovery_test):
// upstream proxy forwarding (allow_direct_connection=false), proxy disconnect queueing & flush, and SetSysNow NodeTimeout.
func TestE2EUpstreamForwardDownstreamPendingAndTimeout(t *testing.T) {
	dir := t.TempDir()
	upstream := startE2EApp(t, dir, e2eNodeOpts{
		id:          0x200,
		name:        "upstream",
		allowDirect: false,
	})
	upListen := upstream.PackDiscovery().GetListen().At(0)
	node1 := startE2EApp(t, dir, e2eNodeOpts{
		id:             0x201,
		name:           "leaf-1",
		proxy:          upListen,
		allowDirect:    false,
		messageTimeout: "2s",
	})
	node2 := startE2EApp(t, dir, e2eNodeOpts{
		id:             0x202,
		name:           "leaf-2",
		proxy:          upListen,
		allowDirect:    false,
		messageTimeout: "2s",
	})

	pumpE2EApps(t, 5*time.Second, func() bool {
		return node1.GetBusNode().GetUpstreamEndpoint() != nil &&
			node2.GetBusNode().GetUpstreamEndpoint() != nil
	}, upstream, node1, node2)

	for _, target := range []*AppInstance{upstream, node1, node2} {
		for _, peer := range []*AppInstance{upstream, node1, node2} {
			target.GetGlobalDiscovery().AddNode(makeNodeDiscovery(peer, 1))
			target.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, peer.PackTopology().ToMessage())
		}
	}

	var mu sync.Mutex
	var gotFrom uint64
	var gotDirect uint64
	var gotPayloads []string
	node2.SetEvtOnForwardRequest(func(_ *AppInstance, s AppMessageSender, m Message) int32 {
		mu.Lock()
		gotFrom = s.ID
		gotDirect = s.DirectSourceID
		gotPayloads = append(gotPayloads, string(m.Data))
		mu.Unlock()
		return 0
	})

	// 1. Upstream proxy forward: node1 -> upstream -> node2 (DirectSourceID must be upstream!).
	require.NoError(t, node1.SendMessage(node2.GetId(), 21, []byte("via-upstream")))
	pumpE2EApps(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotPayloads) == 1
	}, upstream, node1, node2)

	mu.Lock()
	require.Equal(t, "via-upstream", gotPayloads[0])
	require.Equal(t, node1.GetId(), gotFrom)
	require.Equal(t, upstream.GetId(), gotDirect)
	mu.Unlock()

	// 2. Downstream pending message expiry via SetSysNow when handle is unready (B.5 NodeTimeout).
	phantom := etcdcli.NewEtcdDiscoveryNode()
	phantom.CopyFrom(&pb.AtappDiscovery{
		Id:       0x299,
		Name:     "offline-downstream",
		Hostname: upstream.GetBusNode().GetHostname(),
		Listen:   []string{"ipv4://127.0.0.1:1"},
	}, etcdcli.EtcdDataVersion{CreateRevision: 1, ModifyRevision: 1, Version: 1}, 1)
	upstream.GetGlobalDiscovery().AddNode(phantom)
	upstream.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, &pb.AtappTopologyInfo{
		Id:         0x299,
		Name:       "offline-downstream",
		UpstreamId: upstream.GetId(),
	})

	var failedCode atomic.Int32
	var failedPayload atomic.Value
	upstream.SetEvtOnForwardResponse(func(_ *AppInstance, s AppMessageSender, m Message, errCode int32) int32 {
		if s.ID == 0x299 {
			failedCode.Store(errCode)
			failedPayload.Store(string(m.Data))
		}
		return 0
	})
	baseNow := time.Now()
	upstream.SetSysNow(baseNow)
	require.NoError(t, upstream.SendMessage(0x299, 22, []byte("expire-me")))
	epPhantom := upstream.GetEndpointByID(0x299)
	require.NotNil(t, epPhantom)
	require.Equal(t, 1, epPhantom.GetPendingMessageCount())

	upstream.SetSysNow(baseNow.Add(10 * time.Second))
	require.NoError(t, upstream.Tick())
	require.Equal(t, int32(connectors.NodeTimeout), failedCode.Load())
	require.Equal(t, "expire-me", failedPayload.Load())

	// Existing endpoints use the reloaded limits for newly queued messages.
	raw, err := os.ReadFile(upstream.GetConfigFile())
	require.NoError(t, err)
	updated := replaceOnce(string(raw), "message_timeout: 5s", "message_timeout: 3s")
	updated = replaceOnce(updated, "send_buffer_size: 512KB", "send_buffer_size: 512KB\n    send_buffer_number: 1")
	require.NoError(t, os.WriteFile(upstream.GetConfigFile(), []byte(updated), 0o600))
	require.NoError(t, upstream.Reload())
	now := upstream.GetSysNow()
	require.Equal(t, connectors.OK, epPhantom.PushForwardMessage(&Message{Data: []byte("queued")}, now))
	require.Equal(t, now.Add(3*time.Second), epPhantom.GetNextPendingMessageTimeout())
	require.Equal(t, connectors.BufferLimit, epPhantom.PushForwardMessage(&Message{Data: []byte("full")}, now))
}

// Covers C++ Test Groups E & G (atapp_discovery_reconnect_test & atapp_topology_change_test):
// E.1 WatchDelete/missing discovery -> HandleFlagWaitingDiscovery -> WatchPut resume;
// E.2 & E.3 exponential backoff + max try handle removal via SetSysNow;
// G lost_topology grace recovery and force removal + Endpoint GC.
func TestE2EDiscoveryReconnectBackoffAndLostTopology(t *testing.T) {
	dir := t.TempDir()
	upstream := startE2EApp(t, dir, e2eNodeOpts{id: 0x503, name: "up-503", allowDirect: true})
	upListen := upstream.PackDiscovery().GetListen().At(0)

	node1 := startE2EApp(t, dir, e2eNodeOpts{
		id:                   0x501,
		name:                 "n-501",
		proxy:                upListen,
		allowDirect:          true,
		reconnectStart:       "2s",
		reconnectMax:         "8s",
		reconnectMaxTryTimes: 4,
		lostTopologyTimeout:  "30s",
		endpointGCTimeout:    "10s",
	})
	node2 := startE2EApp(t, dir, e2eNodeOpts{
		id:          0x502,
		name:        "n-502",
		proxy:       upListen,
		allowDirect: true,
	})

	pumpE2EApps(t, 5*time.Second, func() bool {
		return node1.GetBusNode().GetUpstreamEndpoint() != nil &&
			node2.GetBusNode().GetUpstreamEndpoint() != nil
	}, upstream, node1, node2)

	d1 := makeNodeDiscovery(node1, 1)
	d2 := makeNodeDiscovery(node2, 1)
	dUp := makeNodeDiscovery(upstream, 1)
	for _, a := range []*AppInstance{upstream, node1, node2} {
		for _, dn := range []*etcdcli.EtcdDiscoveryNode{d1, d2, dUp} {
			a.GetGlobalDiscovery().AddNode(dn)
		}
		for _, peer := range []*AppInstance{upstream, node1, node2} {
			a.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, peer.PackTopology().ToMessage())
		}
	}

	var recvCount atomic.Int32
	node2.SetEvtOnForwardRequest(func(*AppInstance, AppMessageSender, Message) int32 {
		recvCount.Add(1)
		return 0
	})
	require.NoError(t, node1.SendMessage(node2.GetId(), 51, []byte("init-direct")))
	pumpE2EApps(t, 5*time.Second, func() bool {
		return recvCount.Load() == 1 && node1.GetAtbusConnector().IsConnectionHandleReady(node2.GetId())
	}, upstream, node1, node2)

	conn1 := node1.GetAtbusConnector()

	// ---- E.1: Disconnect direct peer + WatchDelete/RemoveNode -> HandleFlagWaitingDiscovery -> WatchPut resume ----
	_ = conn1.Disconnect(node2.GetId())
	// Advance bus Proc past endpoint GC window so direct reconnect does not wait 10s wall clock.
	_, _ = node1.GetBusNode().Proc(time.Now().Add(time.Minute))
	_, _ = node2.GetBusNode().Proc(time.Now().Add(time.Minute))
	node1.GetGlobalDiscovery().RemoveNode(d2)
	conn1.OnDiscoveryEvent(etcdcli.WatchDelete, d2)
	// Detach upstream fallback temporarily (upstream=0) just like C++ E.1 line 270.
	node1.GetTopologyRegistry().UpdatePeer(bt.BusIdType(node2.GetId()), 0, nil)
	conn1.UpdateTopologyPeer(node2.GetId(), 0, nil)

	dbgWait := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.True(t, dbgWait.Exists)
	require.NotZero(t, dbgWait.Flags&connectors.HandleFlagWaitingDiscovery)

	// Re-add d2 and fire WatchPut: HandleFlagWaitingDiscovery must clear immediately!
	node1.GetGlobalDiscovery().AddNode(d2)
	conn1.OnDiscoveryEvent(etcdcli.WatchPut, d2)
	dbgAfterPut := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.Zero(t, dbgAfterPut.Flags&connectors.HandleFlagWaitingDiscovery)

	node1.GetAtbusConnector().UpdateTopology(etcdcli.WatchPut, node2.PackTopology().ToMessage())
	pumpE2EApps(t, 5*time.Second, func() bool {
		return conn1.IsConnectionHandleReady(node2.GetId())
	}, upstream, node1, node2)

	// ---- G: Lost topology recovery before grace deadline ----
	conn1.UpdateTopology(etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: node2.GetId()})
	require.True(t, conn1.HasLostTopologyFlag(node2.GetId()))
	conn1.UpdateTopology(etcdcli.WatchPut, node2.PackTopology().ToMessage())
	require.False(t, conn1.HasLostTopologyFlag(node2.GetId()))

	// ---- E.2 & E.3: Exponential backoff (2s -> 4s -> 8s) and max_try_times=4 handle removal via SetSysNow ----
	t0 := time.Now().Round(0).Add(time.Minute)
	node1.SetSysNow(t0)
	// Remove discovery and upstream fallback so direct peer retry accumulates.
	node1.GetGlobalDiscovery().RemoveNode(d2)
	node1.GetTopologyRegistry().UpdatePeer(bt.BusIdType(node2.GetId()), 0, nil)
	_ = conn1.Disconnect(node2.GetId())
	conn1.SetHandleUnreadyByBusID(node2.GetId())

	// Retry #1 scheduled at t0 + 2s.
	dInfo1 := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.Equal(t, uint32(1), dInfo1.ReconnectRetryTimes)
	require.Equal(t, t0.Add(2*time.Second), dInfo1.ReconnectNextTimepoint)

	// Advance to t0 + 2s -> Retry #2 scheduled at +4s (t0 + 6s).
	node1.SetSysNow(t0.Add(2 * time.Second))
	require.NoError(t, node1.Tick())
	dInfo2 := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.Equal(t, uint32(2), dInfo2.ReconnectRetryTimes)
	require.Equal(t, t0.Add(6*time.Second), dInfo2.ReconnectNextTimepoint)

	// Advance to t0 + 6s -> Retry #3 scheduled at +8s (t0 + 14s).
	node1.SetSysNow(t0.Add(6 * time.Second))
	require.NoError(t, node1.Tick())
	dInfo3 := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.Equal(t, uint32(3), dInfo3.ReconnectRetryTimes)
	require.Equal(t, t0.Add(14*time.Second), dInfo3.ReconnectNextTimepoint)

	// Advance to t0 + 14s -> Retry #4 scheduled at capped +8s (t0 + 22s).
	node1.SetSysNow(t0.Add(14 * time.Second))
	require.NoError(t, node1.Tick())
	dInfo4 := conn1.GetConnectionHandleDebugInfo(node2.GetId())
	require.Equal(t, uint32(4), dInfo4.ReconnectRetryTimes)
	require.Equal(t, t0.Add(22*time.Second), dInfo4.ReconnectNextTimepoint)

	// Advance to t0 + 22s -> tries == max_try_times (4) -> handle removed!
	node1.SetSysNow(t0.Add(22 * time.Second))
	require.NoError(t, node1.Tick())
	require.False(t, conn1.HasConnectionHandle(node2.GetId()))

	// Advance past endpoint_gc_timeout (10s) -> Endpoint is garbage-collected!
	require.NotNil(t, node1.GetEndpointByID(node2.GetId()))
	node1.SetSysNow(t0.Add(33 * time.Second))
	require.NoError(t, node1.Tick())
	require.Nil(t, node1.GetEndpointByID(node2.GetId()))
}
