package libatapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/stretchr/testify/require"
)

func freeLoopback(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}
func runTestProcess(t *testing.T, dir, binary string, args ...string) *os.File {
	t.Helper()
	file, err := os.CreateTemp(dir, "process-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir = dir
	cmd.Stdout = file
	cmd.Stderr = file
	if err = cmd.Start(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if err := file.Close(); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			data, _ := os.ReadFile(file.Name())
			if len(data) > 3000 {
				data = data[len(data)-3000:]
			}
			t.Logf("%s: %s", filepath.Base(binary), data)
		}
	})
	return file
}

// ATAPP_TEST_ETCD points to an etcd binary. Each invocation starts a private
// registry on loopback and uses a fresh data directory and independent apps.
func TestLiveEtcdDiscovery(t *testing.T) {
	exe := os.Getenv("ATAPP_TEST_ETCD")
	if exe == "" {
		t.Skip("set ATAPP_TEST_ETCD to run against a private etcd process")
	}
	dir := t.TempDir()
	client := "http://" + freeLoopback(t)
	peer := "http://" + freeLoopback(t)
	logFile := runTestProcess(t, dir, exe, "--data-dir", filepath.Join(dir, "etcd-data"), "--listen-client-urls", client, "--advertise-client-urls", client, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer, "--initial-cluster", "default="+peer)
	hc := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(12 * time.Second)
	for {
		resp, err := hc.Get(client + "/health")
		if err == nil {
			_, readErr := io.Copy(io.Discard, resp.Body)
			closeErr := resp.Body.Close()
			if resp.StatusCode == 200 && readErr == nil && closeErr == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			data, _ := os.ReadFile(logFile.Name())
			t.Fatalf("etcd startup failed: %s", data)
		}
		time.Sleep(25 * time.Millisecond)
	}
	config := func(id int, name string, upstream ...string) string {
		path := filepath.Join(dir, name+".yaml")
		data := fmt.Sprintf("atapp:\n  id: '%d'\n  name: %s\n  timer:\n    tick_interval: 5ms\n  bus:\n    message_size: 256KB\n    receive_buffer_size: 8MB\n    send_buffer_size: 2MB\n    access_token_max_number: 5\n    access_tokens: [interop-test-only]\n    listen: ['ipv4://%s']\n    topology:\n      rule:\n        allow_direct_connection: true\n  etcd:\n    enable: true\n    path: /libatapp-test/\n    hosts: ['%s']\n", id, name, freeLoopback(t), client)
		if name == "alpha" {
			data += fmt.Sprintf("  external_discovery:\n    - enable: true\n      path: /libatapp-external/\n      hosts: [\x27%s\x27]\n", client)
		}
		if len(upstream) != 0 {
			data = strings.Replace(data, "  bus:\n", "  bus:\n    retry_interval: 100ms\n    proxy: '"+upstream[0]+"'\n", 1)
		}
		if name == "cpp" {
			data += "  metadata:\n    labels: {generation: one}\n  type_name: echo\n  type_id: 7\n  log:\n    level: debug\n    category:\n      - name: default\n        index: 0\n        sink:\n          - type: stderr\n            level: {min: fatal, max: debug}\n"
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var apps []*AppInstance
	start := func(id int, name string, upstream ...string) *AppInstance {
		a := NewAppInstance()
		if err := a.Init([]string{"--config", config(id, name, upstream...), "--pid", filepath.Join(dir, name+".pid"), "start"}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			require.NoError(t, a.Stop())
			deadline := time.Now().Add(5 * time.Second)
			for a.IsInited() && time.Now().Before(deadline) {
				require.NoError(t, a.RunOnce(a.tickTimer))
			}
			if a.IsInited() {
				t.Error("app stop exceeded deadline")
			}
		})
		apps = append(apps, a)
		return a
	}
	a := start(301, "alpha")
	b := start(302, "beta")
	pump := func(done func() bool) {
		t.Helper()
		end := time.Now().Add(10 * time.Second)
		for !done() {
			if time.Now().After(end) {
				t.Fatal("registry or bus event exceeded deadline")
			}
			for _, instance := range apps {
				if instance.IsInited() {
					require.NoError(t, instance.RunOnce(instance.tickTimer))
				}
			}
		}
	}
	pump(func() bool {
		return a.discovery.GetGlobalDiscovery().GetNodeByName("beta") != nil && b.discovery.GetGlobalDiscovery().GetNodeByID(301) != nil && !a.discovery.GetTopology(302).IsNil()
	})
	cluster := a.discovery.GetClusterContext().GetEtcdCluster()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for _, dir := range []string{"topology", "by_id", "by_name"} {
		r, err := cluster.Range(ctx, "/libatapp-test/"+dir, "+1", 0, 0)
		if err != nil || len(r.KVs) != 2 {
			t.Fatal(dir, r, err)
		}
	}
	contexts := a.discovery.GetExternalClusterContexts()
	if len(contexts) != 1 {
		t.Fatalf("external contexts %d", len(contexts))
	}
	pub, err := contexts[0].GetEtcdCluster().Range(ctx, "/libatapp-external/by_id/", "+1", 0, 0)
	if err != nil || len(pub.KVs) != 1 || !bytes.Contains(pub.KVs[0].Value, []byte("alpha")) {
		t.Fatal(pub, err)
	}
	previous := b.GetDiscoveryNodeByID(a.GetId())
	a.UpdateMetadata(func(m *pb.AtappMetadata) {
		m.Name = "parity-pod-12"
		m.Labels["generation"] = "two"
	})
	if a.GetRuntimeStatefulPodIndex() != 12 {
		t.Fatal("stale pod index")
	}
	pump(func() bool {
		return testLabel(previous.GetDiscoveryInfo().GetMetadata().GetLabels(), "generation") == "two"
	})
	if node := b.GetDiscoveryNodeByID(a.GetId()); node != previous || node.GetDiscoveryInfo().GetRuntime().GetStatefulPodIndex() != 12 {
		t.Fatal("remote metadata identity or pod index")
	}
	gotMeta := a.GetMetadata().ToMessage()
	gotMeta.Labels["generation"] = "caller"
	if testLabel(a.GetMetadata().GetLabels(), "generation") != "two" {
		t.Fatal("mutable config escaped")
	}
	var got []string
	b.SetEventHandler("forward_request", func(_ AppImpl, s *AppActionSender) int {
		m := s.Data.PrivateData.(connectors.BusEvent).Message
		got = append(got, string(m.Data))
		return 0
	})
	if err := a.SendMessageByName("beta", 17, []byte("from alpha")); err != nil {
		t.Fatal(err)
	}
	pump(func() bool { return len(got) > 0 })
	if got[0] != "from alpha" {
		t.Fatal(got)
	}
	// Route a worker's selection through the same endpoint as the named send.
	beta := a.GetDiscoveryNodeByName("beta")
	sent := make(chan error, 1)
	require.Equal(t, connectors.OK, a.GetWorkerPoolModule().Spawn(func(WorkerContext) {
		sent <- a.SendMessageToNode(beta, &Message{Type: 18, Data: []byte("from worker")})
	}))
	select {
	case err := <-sent:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("worker send did not return")
	}
	pump(func() bool { return len(got) >= 2 })
	require.Equal(t, "from worker", got[1])
	if cpp := os.Getenv("ATAPP_TEST_CPP_ECHO"); cpp != "" {
		path := config(303, "cpp")
		runTestProcess(t, dir, cpp, "-c", path, "-p", filepath.Join(dir, "cpp.pid"), "start")
		pump(func() bool { return a.discovery.GetGlobalDiscovery().GetNodeByID(303) != nil })
		n := a.discovery.GetGlobalDiscovery().GetNodeByID(303).GetDiscoveryInfo()
		other := NewAppInstance()
		if err := other.LoadConfig(path, "atapp", "", nil); err != nil {
			t.Fatal(err)
		}
		packed := other.PackDiscovery()
		if n.GetName() != "cpp" || len(n.GetIdentity()) == 0 || n.GetId() != packed.GetId() || n.GetTypeId() != packed.GetTypeId() || n.GetTypeName() != packed.GetTypeName() || n.GetHashCode() != packed.GetHashCode() || !n.GetMetadata().Equal(packed.GetMetadata()) {
			t.Fatalf("shared configuration mismatch: C++ %v, Go %v", n, packed)
		}
		// Ask the running C++ peer for its own discovery view over its command channel.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, cpp, "-c", path, "run", "list-discovery")
		cmd.Dir = dir
		output, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(output), "alpha") {
			t.Fatalf("C++ discovery view: %v %s", err, output)
		}
		var echo, reverse string
		a.SetEventHandler("forward_request", func(_ AppImpl, s *AppActionSender) int {
			msg := s.Data.PrivateData.(connectors.BusEvent).Message
			if msg.SourceId == 303 {
				switch msg.Type {
				case 33:
					echo = string(msg.Data)
				case 34:
					reverse = string(msg.Data)
				}
			}
			return 0
		})
		if err := a.SendMessageByName("cpp", 33, []byte("go-to-cpp-payload")); err != nil {
			t.Fatal(err)
		}
		// The C++ sample echoes the exact type and payload from its request handler.
		pump(func() bool { return echo == "go-to-cpp-payload" })
		cmd = exec.CommandContext(ctx, cpp, "-c", path, "run", "transfer", "301", "cpp-to-go-payload", "34")
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("C++ transfer: %v %s", err, out)
		}
		pump(func() bool { return reverse == "cpp-to-go-payload" })

	}
	commandCtx, stopCommand := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCommand()
	reply := make(chan error, 1)
	go func() {
		rows, err := connectors.RunCommand(commandCtx, a.GetId(), a.config.ConfigPb, []string{"list-discovery"})
		if err == nil && !bytes.Contains(bytes.Join(rows, nil), []byte("beta")) {
			err = fmt.Errorf("missing beta in discovery command response")
		}
		reply <- err
	}()
	pump(func() bool {
		select {
		case err := <-reply:
			if err != nil {
				t.Fatal(err)
			}
			return true
		default:
			return false
		}
	})
	// Exercise both directions across a passive downstream and a transitive upstream.
	child := start(304, "child", a.PackDiscovery().GetListen().At(0))
	pump(func() bool { return a.discovery.GetTopology(304).GetUpstreamId() == a.GetId() })
	leaf := start(305, "leaf", child.PackDiscovery().GetListen().At(0))
	pump(func() bool {
		return a.discovery.GetTopology(305).GetUpstreamId() == child.GetId() &&
			leaf.discovery.GetTopology(304).GetUpstreamId() == a.GetId() &&
			a.GetDiscoveryNodeByID(305) != nil && leaf.GetDiscoveryNodeByID(301) != nil
	})
	messages := map[uint64]string{}
	handler := func(_ AppImpl, s *AppActionSender) int {
		m := s.Data.PrivateData.(connectors.BusEvent).Message
		messages[m.SourceId] = string(m.Data)
		return 0
	}
	leaf.SetEventHandler("forward_request", handler)
	a.SetEventHandler("forward_request", handler)
	if err := a.SendMessage(305, 40, []byte("downstream")); err != nil {
		t.Fatal(err)
	}
	if err := leaf.SendMessage(301, 41, []byte("upstream")); err != nil {
		t.Fatal(err)
	}
	pump(func() bool { return messages[301] == "downstream" && messages[305] == "upstream" })
	sibling := start(306, "sibling", child.PackDiscovery().GetListen().At(0))
	pump(func() bool {
		return a.GetTopologyPeer(306) != nil && a.GetDiscoveryNodeByID(306) != nil && a.discovery.GetTopology(306).GetUpstreamId() == 304
	})
	received := map[uint64][]string{}
	for _, target := range []*AppInstance{leaf, sibling} {
		target.SetEventHandler("forward_request", func(_ AppImpl, s *AppActionSender) int {
			msg := s.Data.PrivateData.(connectors.BusEvent).Message
			received[target.GetId()] = append(received[target.GetId()], string(msg.Data))
			return 0
		})
		if err := a.SendMessage(target.GetId(), 42, []byte("before")); err != nil {
			t.Fatal(err)
		}
	}
	pump(func() bool { return len(received[305]) == 1 && len(received[306]) == 1 })
	if code := a.transport.bus.Disconnect(child.GetId()); code != connectors.OK {
		t.Fatal(code)
	}
	a.processTransport()
	for _, id := range []uint64{305, 306} {
		ep := a.GetEndpointByID(id)
		if ep == nil || ep.GetReadyConnectionHandle() != nil {
			t.Fatalf("route %d still ready after proxy disconnected", id)
		}
		for _, payload := range []string{"first", "second", "third"} {
			if err := a.SendMessage(id, 42, []byte(payload)); err != nil {
				t.Fatal(err)
			}
		}
		if n := ep.GetPendingMessageCount(); n != 3 {
			t.Fatalf("route %d queued %d", id, n)
		}
	}
	pump(func() bool { return len(received[305]) >= 4 && len(received[306]) >= 4 })
	for _, id := range []uint64{305, 306} {
		if !slices.Equal(received[id], []string{"before", "first", "second", "third"}) || a.GetEndpointByID(id).GetPendingMessageCount() != 0 {
			t.Fatalf("recovered route %d: %v", id, received[id])
		}
	}
	b.discovery.DisableDiscovery()
	pump(func() bool { return a.discovery.GetGlobalDiscovery().GetNodeByID(302) == nil })
	require.Nil(t, a.GetEndpointByID(302))
	require.Nil(t, a.GetEndpointByName("beta"))
	require.Nil(t, a.MutableEndpoint(beta))
	b.discovery.EnableDiscovery()
	pump(func() bool { return a.discovery.GetGlobalDiscovery().GetNodeByID(302) != nil })
	require.NoError(t, a.SendMessageByName("beta", 19, []byte("rejoined")))
	pump(func() bool { return len(got) >= 3 })
	require.Equal(t, "rejoined", got[2])

	require.NoError(t, b.Stop())
	pump(func() bool { return b.IsClosed() && a.discovery.GetGlobalDiscovery().GetNodeByID(302) == nil })
}
