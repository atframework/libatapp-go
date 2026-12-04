package etcdcli

import (
	"bytes"
	log "github.com/atframework/atframe-utils-go/log"
	"log/slog"
	"strings"

	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

func TestDiscoveryRingModesAndMetadata(t *testing.T) {
	var s EtcdDiscoverySet
	for i, name := range []string{"alpha", "beta", "gamma"} {
		n := &EtcdDiscoveryNode{}
		n.CopyFrom(&pb.AtappDiscovery{Id: uint64(i + 1), Name: name, Metadata: &pb.AtappMetadata{Labels: map[string]string{"group": name}}}, EtcdDataVersion{}, 1)
		s.AddNode(n)
	}
	point := s.GetNodeHashByConsistentHash([]byte("test"), nil)
	out := make([]NodeHash, 256)
	for mode := SearchAll; mode <= SearchNextCompactUniqueNode; mode++ {
		count := s.LowerBoundNodeHashByConsistentHash(out, point, nil, mode)
		switch mode {
		case SearchAll:
			if count != 240 {
				t.Fatal(mode, count)
			}
		case SearchNextNode:
			if count != 239 {
				t.Fatal(mode, count)
			}
		case SearchUniqueNode, SearchCompactUniqueNode:
			if count != 3 {
				t.Fatal(mode, count)
			}
		case SearchNextUniqueNode, SearchNextCompactUniqueNode:
			if count != 2 {
				t.Fatal(mode, count)
			}
		}
		seen := map[*EtcdDiscoveryNode]bool{}
		for _, v := range out[:count] {
			if mode&SearchUniqueNode != 0 && seen[v.Node] {
				t.Fatal("duplicate node", mode)
			}
			seen[v.Node] = true
		}
	}
	rule := &pb.AtappMetadata{Labels: map[string]string{"group": "beta"}}
	if n := s.GetNodeByRoundRobin(rule); n != s.GetNodeByID(2) {
		t.Fatal(n)
	}
	s.RemoveNodeByName("beta")
	if s.GetNodeByRandom(rule) != nil {
		t.Fatal("removed node still indexed")
	}
}
func TestMurmurVectors(t *testing.T) {
	// Published MurmurHash3_x64_128 vectors, little-endian 64-bit words.
	for _, tc := range []struct {
		input  string
		lo, hi uint64
	}{{"", 0, 0}, {"foo", 0xe271865701f54561, 0x7eaf87e42bba7d87}, {"hello", 0xcbd8a7b341bd9b02, 0x5b1e906a48ae1d19}} {
		a, b := MurmurHash3X64_128([]byte(tc.input), 0)
		if a != tc.lo || b != tc.hi {
			t.Fatalf("%q: %x %x", tc.input, a, b)
		}
	}
}
func TestClusterRegistrationWatchAndClose(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	cursor := make(chan int64, 1)
	put := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		calls = append(calls, r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"4321","TTL":"31"}`)
		case "/v3/kv/range":
			_, _ = io.WriteString(w, `{"header":{"revision":"41"},"kvs":[]}`)
		case "/v3/kv/put":
			put <- body
			_, _ = io.WriteString(w, "{}")
		case "/v3/watch":
			create := body["create_request"].(map[string]any)
			cursor <- int64(create["start_revision"].(float64))
			_, _ = io.WriteString(w, `{"result":{"header":{"revision":"42"},"events":[{"type":"PUT","kv":{"key":"aw==","value":"dg==","version":"1"}}]}}`+"\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/v3/kv/lease/revoke":
			_, _ = io.WriteString(w, "{}")
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := NewEtcdCluster(&pb.AtappEtcd{Cluster: &pb.AtappEtcdCluster{AutoUpdate: false}, Hosts: []string{server.URL}}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-c.Close(true):
		case <-time.After(2 * time.Second):
			t.Error("cluster failed to stop")
		}
	}()
	transitions := make(chan string, 3)
	c.AddOnEventDown(func(*EtcdCluster) { transitions <- "down" }, true)
	cancelUp := c.AddOnEventUp(func(*EtcdCluster) { transitions <- "up" })
	defer cancelUp()
	a := NewEtcdKeepalive(c, "/services/a")
	a.SetCheckerValue("mine")
	a.SetValue("mine")
	if !c.AddKeepalive(a) || c.AddKeepalive(a) {
		t.Fatal("actor ownership")
	}
	w := NewEtcdWatcher(c, "/services")
	frames := make(chan WatchResponse, 2)
	w.SetEventHandler(func(r WatchResponse) { frames <- r })
	if !c.AddWatcher(w) {
		t.Fatal("watcher ownership")
	}
	c.Tick()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	select {
	case b := <-put:
		if b["key"] != "L3NlcnZpY2VzL2E=" || b["value"] != "bWluZQ==" || b["lease"] != float64(4321) {
			t.Fatal(b)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case rev := <-cursor:
		if rev != 42 {
			t.Fatal(rev)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < 2; i++ {
		select {
		case f := <-frames:
			if f.Snapshot != (i == 0) || i == 1 && (len(f.Events) != 1 || string(f.Events[0].KV.Value) != "v") {
				t.Fatal(f)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case <-c.Close(true):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, want := range []string{"down", "up", "down"} {
		select {
		case actual := <-transitions:
			if want != actual {
				t.Fatalf("cluster event %s, want %s", actual, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if !slices.Contains(calls, "/v3/kv/lease/revoke") {
		t.Fatal(calls)
	}
}

func TestRegistryTLSOriginAndProxyCredentials(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	keyPair := server.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(keyPair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.der"), filepath.Join(dir, "key.der")
	if err = os.WriteFile(certFile, keyPair.Certificate[0], 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(keyFile, key, 0600); err != nil {
		t.Fatal(err)
	}
	settings := &pb.AtappEtcdSsl{VerifyPeer: true, SslClientCert: certFile, SslClientCertType: "DER", SslClientKey: keyFile, SslClientKeyType: "der", SslCipherList: "ECDHE-RSA-AES128-GCM-SHA256", SslCipherListTls13: "TLS_AES_128_GCM_SHA256"}
	origin, err := registryTLS(settings, false)
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := registryTLS(settings, true)
	if err != nil || len(proxy.Certificates) != 0 || len(origin.Certificates) != 1 || origin.InsecureSkipVerify {
		t.Fatal(err)
	}
	if len(origin.CipherSuites) != 1 || origin.CipherSuites[0] != tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 {
		t.Fatal(origin.CipherSuites)
	}
	for _, tc := range []struct {
		id uint16
		ok bool
	}{{tls.TLS_AES_128_GCM_SHA256, true}, {tls.TLS_AES_256_GCM_SHA384, false}} {
		if err := origin.VerifyConnection(tls.ConnectionState{Version: tls.VersionTLS13, CipherSuite: tc.id}); (err == nil) != tc.ok {
			t.Fatal(err)
		}
	}
}

func TestWatchCompactResnapshots(t *testing.T) {
	var ranges, watches atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/kv/range":
			rev := 10
			if ranges.Add(1) > 1 {
				rev = 40
			}
			_, _ = fmt.Fprintf(w, "{\"header\":{\"revision\":%d}}", rev)
		case "/v3/watch":
			var body struct {
				Create struct {
					Start int64 `json:"start_revision"`
				} `json:"create_request"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			if watches.Add(1) == 1 {
				if body.Create.Start != 11 {
					t.Errorf("first watch: %d", body.Create.Start)
				}
				_, _ = io.WriteString(w, `{"result":{"header":{"revision":40},"canceled":true,"compact_revision":25}}`)
				return
			}
			if body.Create.Start != 41 {
				t.Errorf("watch after compact: %d", body.Create.Start)
			}
			_, _ = io.WriteString(w, `{"result":{"header":{"revision":41},"created":true}}`)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := NewEtcdCluster(&pb.AtappEtcd{Cluster: &pb.AtappEtcdCluster{AutoUpdate: false}, Hosts: []string{server.URL}}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { <-c.Close(false) }()
	w := NewEtcdWatcher(c, "/nodes")
	o := w.GetOptions()
	o.RetryInterval = time.Hour
	w.SetOptions(o)
	frames := make(chan WatchResponse, 8)
	w.SetEventHandler(func(r WatchResponse) { frames <- r })
	c.AddWatcher(w)
	c.Tick()
	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()
	var snapshots []int64
	for {
		select {
		case r := <-frames:
			if r.Snapshot {
				snapshots = append(snapshots, r.Header.Revision)
			}
			if r.Created {
				if !slices.Equal(snapshots, []int64{10, 40}) {
					t.Fatal(snapshots)
				}
				return
			}
		case <-timeout.C:
			t.Fatal("compaction recovery timed out")
		}
	}
}

func TestPreparedRequestAndShutdownCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Example") != "custom" {
			t.Error("lost custom header")
		}
		var b struct{ Limit, Revision int64 }
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b.Limit != 5 || b.Revision != 7 {
			t.Error(b, err)
		}
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	c, err := NewEtcdCluster(&pb.AtappEtcd{Cluster: &pb.AtappEtcdCluster{AutoUpdate: false}, Hosts: []string{server.URL}}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Abort()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.CreateRequestKVSet(ctx, "k", nil, true, false, false, false); err == nil {
		t.Fatal("assigned missing lease")
	}
	req, err := c.CreateRequestKVGet(ctx, "k", "+1", 5, 7)
	if err != nil || c.GetStats().SumCreateRequests != 1 {
		t.Fatal(err, c.GetStats())
	}
	req.Header.Set("X-Example", "custom")
	done := make(chan error, 1)
	go func() { done <- c.ExecuteRequest(req, nil) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-c.Close(false):
	case <-ctx.Done():
		t.Fatal("shutdown did not cancel request")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := c.CreateRequestKVDel(ctx, "k", "", false); err == nil {
		t.Fatal("request created after close")
	}
}

func TestClusterFlagsAndLogLevels(t *testing.T) {
	c, err := NewEtcdCluster(&pb.AtappEtcd{Cluster: &pb.AtappEtcdCluster{AutoUpdate: false}, Hosts: []string{"http://localhost:1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { <-c.Close(false) }()
	var output bytes.Buffer
	logger := log.NewLogger(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}), &log.DefaultGetTime{})
	c.SetLogger(logger, slog.LevelError, slog.LevelDebug)
	up, down := 0, 0
	c.AddOnEventUp(func(c *EtcdCluster) {
		if !c.IsRunning() {
			t.Error("running flag missing")
		}
		up++
	})
	c.AddOnEventDown(func(*EtcdCluster) { down++ })
	c.SetFlag(ClusterRunning, true)
	c.SetFlag(ClusterRunning, true)
	c.SetFlag(ClusterRunning, false)
	if up != 1 || down != 1 || c.GetLogger() != logger {
		t.Fatal(up, down)
	}
	c.logRequest("startup", c.IsReady(), false)
	c.SetFlag(ClusterReady, true)
	c.logRequest("ready", c.IsReady(), false)
	if strings.Contains(output.String(), "startup") || !strings.Contains(output.String(), "ready") {
		t.Fatal(output.String())
	}
	c.SetFlag(ClusterPreviousRequestTimeout, true)
	req, err := c.CreateRequestKVGet(context.Background(), "k", "", 0, 0)
	if err != nil || !req.Close || c.CheckFlag(ClusterPreviousRequestTimeout) {
		t.Fatal(req, err)
	}
	c.SetFlag(ClusterClosing, true)
	if !c.CheckFlag(ClusterRunning | ClusterClosing) {
		t.Fatal("closing flag")
	}
	// Closing through the public API must still release workers after a caller sets the flag.
	select {
	case <-c.Close(false):
	case <-time.After(time.Second):
		t.Fatal("close hung")
	}
}

func TestDisableLeaseCancelsGrant(t *testing.T) {
	entered, cancelled := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/lease/grant" {
			_, _ = w.Write([]byte("{}"))
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		close(entered)
		<-r.Context().Done()
		close(cancelled)
	}))
	defer srv.Close()
	c, err := NewEtcdCluster(&pb.AtappEtcd{Cluster: &pb.AtappEtcdCluster{AutoUpdate: false}, Hosts: []string{srv.URL}}, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { <-c.Close(false) }()
	c.SetFlag(ClusterEnableLease, true)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no lease request")
	}
	c.SetFlag(ClusterEnableLease, false)
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("lease request still active")
	}
	if c.CheckFlag(ClusterEnableLease) || c.GetLease() != 0 {
		t.Fatal("cancelled grant persisted")
	}
}
