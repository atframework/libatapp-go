package etcdcli

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	log "github.com/atframework/atframe-utils-go/log"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"golang.org/x/crypto/ocsp"
	"google.golang.org/protobuf/types/known/durationpb"
	"log/slog"
)

func closeRegressionCluster(t *testing.T, c *EtcdCluster) {
	t.Helper()
	select {
	case <-c.Close(false):
	case <-time.After(2 * time.Second):
		t.Error("cluster close timed out")
		return
	}
	select {
	case <-c.workersDone:
	case <-time.After(2 * time.Second):
		t.Error("cluster workers did not stop")
	}
}

func runRegressionTicks(c *EtcdCluster) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.Tick()
			case <-stop:
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

func regressionConfig(host string) *pb.AtappEtcd {
	return &pb.AtappEtcd{
		Hosts:     []string{host},
		Cluster:   &pb.AtappEtcdCluster{AutoUpdate: false},
		Keepalive: &pb.AtappEtcdKeepalive{Timeout: durationpb.New(time.Second), Ttl: durationpb.New(40 * time.Millisecond), RetryInterval: durationpb.New(5 * time.Millisecond)},
		Request:   &pb.AtappEtcdRequest{Timeout: durationpb.New(500 * time.Millisecond), InitializationTimeout: durationpb.New(500 * time.Millisecond)},
	}
}

func BenchmarkIdleClusterActivation(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			c := &EtcdCluster{running: true, ready: true, lease: 1}
			for range count {
				w := NewEtcdWatcher(c, "/peer")
				w.index = len(c.watchers)
				w.active = true
				c.watchers = append(c.watchers, w)
				a := NewEtcdKeepalive(c, "/peer")
				a.index = len(c.actors)
				a.lease, a.applied, a.checked, a.passed = 1, a.generation, true, true
				c.actors = append(c.actors, a)
			}
			b.ReportAllocs()
			for b.Loop() {
				c.activate(false)
			}
		})
	}
}

func TestClusterActivationTracksPendingWork(t *testing.T) {
	var puts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/kv/put" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		puts.Add(1)
		_, _ = io.WriteString(w, `{}`)
	}))
	defer server.Close()
	c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	first, second := NewEtcdWatcher(c, "/a"), NewEtcdWatcher(c, "/b")
	if !c.AddWatcher(first) || !c.AddWatcher(second) || !c.RemoveWatcher(first) || !c.RemoveWatcher(second) || len(c.pendingWatchers) != 0 {
		t.Fatal("removal retained a pending watcher or lost the moved watcher's index")
	}
	c.running, c.lease = true, 1
	a, b := NewEtcdKeepalive(c, "/shared"), NewEtcdKeepalive(c, "/shared")
	if !c.AddKeepalive(a) || !c.AddKeepalive(b) {
		t.Fatal("failed to add keepalives")
	}
	c.jobs.Wait()
	check := func(changed bool, want int32) {
		t.Helper()
		c.activate(changed)
		c.jobs.Wait()
		if got := puts.Swap(0); got != want {
			t.Fatalf("got %d registration writes, want %d", got, want)
		}
	}
	check(false, 2)
	a.SetValue("first")
	a.SetValue("latest")
	check(false, 1)
	a.SetValue("latest")
	check(false, 0)
	b.ResetValueChanged()
	check(false, 1)
	check(true, 2)
	a.SetValue("removed")
	if !c.RemoveKeepalive(a) || len(c.deletions) != 0 {
		t.Fatal("shared key was deleted too early")
	}
	b.SetValue("moved")
	check(false, 1)
	if !c.RemoveKeepalive(b) || len(c.deletions) != 1 {
		t.Fatal("last owner did not queue deletion")
	}
}

func TestTickSlowActorsAndMembersDoNotBlockLease(t *testing.T) {
	// Both actor writes and member discovery remain blocked while two lease
	// renewals must complete. The two writes also prove per-actor concurrency.
	memberStarted := make(chan struct{})
	actorStarted := make(chan string, 2)
	keepalives := make(chan struct{}, 4)
	releaseActors := make(chan struct{})
	releaseMembers := make(chan struct{})
	var releaseOnce sync.Once
	releaseSlowRequests := func() {
		releaseOnce.Do(func() {
			close(releaseActors)
			close(releaseMembers)
		})
	}
	var memberOnce sync.Once
	var actorsMu sync.Mutex
	actorRunning := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/cluster/member/list":
			memberOnce.Do(func() { close(memberStarted) })
			select {
			case <-releaseMembers:
			case <-r.Context().Done():
			}
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
		case "/v3/lease/keepalive":
			select {
			case keepalives <- struct{}{}:
			default:
			}
			_, _ = io.WriteString(w, `{"result":{"ID":"100","TTL":"1"}}`)
		case "/v3/kv/put":
			var body struct{ Key string }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			key, _ := base64.StdEncoding.DecodeString(body.Key)
			path := string(key)
			actorsMu.Lock()
			actorRunning[path]++
			if actorRunning[path] != 1 {
				t.Errorf("actor %s re-entered", path)
			}
			actorsMu.Unlock()
			actorStarted <- path
			select {
			case <-releaseActors:
				_, _ = io.WriteString(w, `{}`)
			case <-r.Context().Done():
			}
			actorsMu.Lock()
			actorRunning[path]--
			actorsMu.Unlock()
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	defer releaseSlowRequests()
	cfg := regressionConfig(server.URL)
	cfg.Cluster = &pb.AtappEtcdCluster{AutoUpdate: true, UpdateInterval: durationpb.New(time.Hour), RetryInterval: durationpb.New(5 * time.Millisecond)}
	c, err := NewEtcdCluster(cfg, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	stopTicks := runRegressionTicks(c)
	defer stopTicks()
	for _, path := range []string{"/slow/a", "/slow/b"} {
		if !c.AddKeepalive(NewEtcdKeepalive(c, path)) {
			t.Fatalf("add actor %s", path)
		}
	}
	startedActors := make(map[string]bool, 2)
	for range 2 {
		select {
		case got := <-actorStarted:
			startedActors[got] = true
		case <-time.After(time.Second):
			t.Fatal("actors did not start concurrently")
		}
	}
	if !startedActors["/slow/a"] || !startedActors["/slow/b"] {
		t.Fatalf("unexpected actor starts: %v", startedActors)
	}
	select {
	case <-memberStarted:
	case <-time.After(time.Second):
		t.Fatal("member request did not start")
	}
	for i := 0; i < 2; i++ {
		select {
		case <-keepalives:
		case <-time.After(time.Second):
			t.Fatal("slow actor or member request blocked lease renewal")
		}
	}
	releaseSlowRequests()
}

func TestSlowAuthenticationRenewalDoesNotBlockLease(t *testing.T) {
	// Token renewal runs independently of a due lease. The authorization has no
	// colon, also covering token generation comparison for that valid form.
	granted := make(chan struct{}, 1)
	renewStarted := make(chan struct{})
	keepalive := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/auth/authenticate":
			_, _ = io.WriteString(w, `{"token":"token"}`)
		case "/v3/auth/user/get":
			close(renewStarted)
			<-release
		case "/v3/lease/grant":
			if r.Header.Get("Authorization") != "token" {
				t.Error("lease grant did not receive authenticated token")
			}
			granted <- struct{}{}
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
		case "/v3/lease/keepalive":
			keepalive <- struct{}{}
			_, _ = io.WriteString(w, `{"result":{"ID":"100","TTL":"1"}}`)
		}
	}))
	defer server.Close()
	defer close(release)
	cfg := regressionConfig(server.URL)
	cfg.Authorization = "user"
	c, err := NewEtcdCluster(cfg, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	stopTicks := runRegressionTicks(c)
	defer stopTicks()
	c.SetFlag(ClusterEnableLease, true)
	select {
	case <-granted:
	case <-time.After(time.Second):
		t.Fatal("authenticated lease grant did not complete")
	}
	c.mu.Lock()
	c.nextAuth = time.Now().Add(-time.Second)
	c.mu.Unlock()
	select {
	case <-renewStarted:
	case <-time.After(time.Second):
		t.Fatal("token renewal did not start")
	}
	select {
	case <-keepalive:
	case <-time.After(time.Second):
		t.Fatal("slow token renewal blocked lease keepalive")
	}
}

func TestAddKeepaliveActivatesImmediatelyWhenClusterRunning(t *testing.T) {
	// Adding an actor to an active cluster starts its write without requiring
	// another external Tick call.
	up := make(chan struct{}, 1)
	put := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
		case "/v3/kv/put":
			put <- struct{}{}
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer server.Close()
	c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	c.AddOnEventUp(func(*EtcdCluster) { up <- struct{}{} })
	c.SetFlag(ClusterEnableLease, true)
	select {
	case <-up:
	case <-time.After(time.Second):
		t.Fatal("cluster did not become active")
	}
	c.AddKeepalive(NewEtcdKeepalive(c, "/eager"))
	select {
	case <-put:
	case <-time.After(time.Second):
		t.Fatal("active cluster did not eagerly start actor")
	}
}

func TestLeaseRequestTimeoutBoundedByInterval(t *testing.T) {
	// A stalled keepalive must be cancelled at the keepalive period, rather
	// than at the much larger ordinary HTTP timeout.
	entered := make(chan time.Time, 16)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
		case "/v3/lease/keepalive":
			select {
			case entered <- time.Now():
			default:
			}
			<-release
		}
	}))
	defer server.Close()
	defer close(release)
	cfg := regressionConfig(server.URL)
	cfg.Keepalive.Ttl = durationpb.New(60 * time.Millisecond)
	cfg.Request.Timeout = durationpb.New(2 * time.Second)
	cfg.Request.InitializationTimeout = durationpb.New(2 * time.Second)
	c, err := NewEtcdCluster(cfg, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	stopTicks := runRegressionTicks(c)
	defer stopTicks()
	c.SetFlag(ClusterEnableLease, true)
	var started time.Time
	select {
	case started = <-entered:
	case <-time.After(time.Second):
		t.Fatal("keepalive did not start")
	}
	select {
	case next := <-entered:
		if elapsed := next.Sub(started); elapsed > 500*time.Millisecond {
			t.Fatalf("next lease attempt took %s, exceeds keepalive-bounded timeout", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("stalled lease request inherited ordinary HTTP timeout")
	}
}

func TestUpdateMembersRejectsMalformedListsAndRecovers(t *testing.T) {
	// Malformed successful responses invalidate discovered hosts and return an
	// error. A later valid response can recover through configured hosts.
	for _, tc := range []struct {
		name    string
		payload string
	}{
		{name: "missing", payload: `{}`},
		{name: "not an array", payload: `{"members":{}}`},
		{name: "no usable URL", payload: `{"members":[{"clientURLs":[""]}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var response atomic.Value
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, response.Load().(string))
			})
			server := httptest.NewServer(handler)
			defer server.Close()
			dynamic := httptest.NewServer(handler)
			defer dynamic.Close()
			c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer closeRegressionCluster(t, c)
			c.SetConfEtcdMembersAutoUpdateHosts(true)
			response.Store(`{"members":[{"clientURLs":["` + dynamic.URL + `"]}]}`)
			if err := c.updateMembers(context.Background()); err != nil {
				t.Fatal(err)
			}
			response.Store(tc.payload)
			if err := c.updateMembers(context.Background()); err == nil {
				t.Fatal("malformed member list reported success")
			}
			if hosts := c.GetAvailableHosts(); !slices.Equal(hosts, []string{server.URL}) {
				t.Fatalf("stale dynamic hosts retained instead of configured fallback: %v", hosts)
			}
			if stats := c.GetStats(); stats.SumErrorRequests != 1 || stats.ContinueErrorRequests != 1 || stats.SumSuccessRequests != 1 {
				t.Fatalf("malformed member response statistics: %+v", stats)
			}
			response.Store(`{"members":[{"clientURLs":["` + server.URL + `"]}]}`)
			if err := c.updateMembers(context.Background()); err != nil {
				t.Fatalf("member recovery failed: %v", err)
			}
			if hosts := c.GetAvailableHosts(); !slices.Equal(hosts, []string{server.URL}) {
				t.Fatalf("hosts after recovery: %v", hosts)
			}
		})
	}
}

func TestWatcherReconnectsAfterTimeoutAndEOF(t *testing.T) {
	// Clean EOF and the configured watch timeout both bypass RetryInterval.
	for _, tc := range []struct {
		name    string
		eof     bool
		timeout time.Duration
	}{{name: "HTTP 200 EOF", eof: true, timeout: time.Hour}, {name: "normal timeout", timeout: 40 * time.Millisecond}} {
		t.Run(tc.name, func(t *testing.T) {
			var watches atomic.Int32
			secondWatch := make(chan struct{})
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v3/kv/range":
					_, _ = io.WriteString(w, `{"header":{"revision":"10"}}`)
				case "/v3/watch":
					if watches.Add(1) == 2 {
						close(secondWatch)
					}
					if tc.eof && watches.Load() == 1 {
						_, _ = io.WriteString(w, `{"result":{"header":{"revision":"10"},"created":true}}`)
						return
					}
					_, _ = io.WriteString(w, `{"result":{"header":{"revision":"10"},"created":true}}`+"\n")
					w.(http.Flusher).Flush()
					select {
					case <-release:
					case <-r.Context().Done():
					}
				}
			}))
			defer server.Close()
			defer close(release)
			c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer closeRegressionCluster(t, c)
			watcher := NewEtcdWatcher(c, "/nodes")
			watcher.SetOptions(WatchOptions{RetryInterval: time.Hour, RequestTimeout: tc.timeout, GetRequestTimeout: time.Second, ProgressNotify: true})
			c.AddWatcher(watcher)
			c.Tick()
			select {
			case <-secondWatch:
			case <-time.After(time.Second):
				t.Fatal("watch did not reconnect immediately")
			}
		})
	}
}

func TestWatcherRetryRangeUsesOrdinaryHTTPTimeout(t *testing.T) {
	// The single-key retry range is not a large snapshot and must use the
	// ordinary request timeout even when GetRequestTimeout is very large.
	var ranges atomic.Int32
	nextRange := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/kv/range":
			switch ranges.Add(1) {
			case 1:
				_, _ = io.WriteString(w, `{"header":{"revision":"10"}}`)
			case 2:
				<-release
			case 3:
				close(nextRange)
				_, _ = io.WriteString(w, `{}`)
			default:
				_, _ = io.WriteString(w, `{}`)
			}
		case "/v3/watch":
			_, _ = io.WriteString(w, `{"result":{"header":{"revision":"10"},"created":true}}`)
		}
	}))
	defer server.Close()
	defer close(release)
	cfg := regressionConfig(server.URL)
	cfg.Request.Timeout = durationpb.New(40 * time.Millisecond)
	cfg.Request.InitializationTimeout = durationpb.New(40 * time.Millisecond)
	c, err := NewEtcdCluster(cfg, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	watcher := NewEtcdWatcher(c, "/nodes")
	watcher.SetOptions(WatchOptions{RetryInterval: 5 * time.Millisecond, RequestTimeout: time.Second, GetRequestTimeout: 5 * time.Second, ProgressNotify: true})
	c.AddWatcher(watcher)
	c.Tick()
	select {
	case <-nextRange:
	case <-time.After(time.Second):
		t.Fatal("retry range inherited snapshot timeout or reconnect delay")
	}
}

func TestClusterResetFromCallbacks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v3/lease/grant" {
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
			return
		}
		_, _ = io.WriteString(w, `{"header":{"revision":"10"}}`)
	}))
	defer server.Close()
	for _, source := range []string{"watcher", "checker", "decoder", "state"} {
		t.Run(source, func(t *testing.T) {
			c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
			if err != nil {
				t.Fatal(err)
			}
			requested := make(chan (<-chan struct{}), 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			reset := func() {
				c.Reset()
				requested <- c.RequestReset()
				<-release
			}
			switch source {
			case "watcher":
				w := NewEtcdWatcher(c, "/nodes")
				w.SetEventHandler(func(WatchResponse) { reset() })
				c.AddWatcher(w)
				c.Tick()
			case "checker":
				a := NewEtcdKeepalive(c, "/node")
				a.SetChecker(func(string) bool { reset(); return true })
				c.AddKeepalive(a)
			case "decoder":
				req, err := c.CreateRequestKVGet(t.Context(), "k", "", 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				go func() {
					_ = c.ExecuteRequest(req, func(*json.Decoder) error { reset(); return nil })
				}()
			case "state":
				c.AddOnEventUp(func(*EtcdCluster) { reset() })
				go c.SetFlag(ClusterRunning, true)
			}
			var done <-chan struct{}
			select {
			case done = <-requested:
			case <-time.After(2 * time.Second):
				t.Fatal("Reset waited for its own callback")
			}
			if done != c.RequestReset() {
				t.Fatal("overlapping resets did not share a completion signal")
			}
			select {
			case <-done:
				t.Fatal("reset completed before the callback exited")
			default:
			}
			unblock()
			select {
			case <-done:
				if len(c.GetConfHosts()) != 0 || !c.AddWatcher(NewEtcdWatcher(c, "/new")) {
					t.Fatal("reset did not restore a reusable cluster")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("reset did not finish")
			}
			closeRegressionCluster(t, c)
		})
	}
}

func TestCallbacksCanWaitForClose(t *testing.T) {
	// Every callback family may synchronously wait for Close. Close does not
	// include the currently executing callback in its WaitGroup barrier.
	t.Run("watcher and RemoveWatcher", func(t *testing.T) {
		for _, remove := range []bool{false, true} {
			t.Run(fmt.Sprint(remove), func(t *testing.T) {
				release := make(chan struct{})
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/v3/kv/range":
						_, _ = io.WriteString(w, `{"header":{"revision":"10"}}`)
					case "/v3/watch":
						_, _ = io.WriteString(w, `{"result":{"header":{"revision":"11"},"created":true}}`+"\n")
						w.(http.Flusher).Flush()
						select {
						case <-release:
						case <-r.Context().Done():
						}
					}
				}))
				defer server.Close()
				defer close(release)
				c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				watcher := NewEtcdWatcher(c, "/nodes")
				watcher.SetEventHandler(func(response WatchResponse) {
					if response.Snapshot {
						return
					}
					if remove && !c.RemoveWatcher(watcher) {
						t.Error("watcher could not remove itself")
					}
					<-c.Close(false)
					close(done)
				})
				c.AddWatcher(watcher)
				c.Tick()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("watcher callback deadlocked in Close")
				}
				closeRegressionCluster(t, c)
			})
		}
	})
	t.Run("up and down", func(t *testing.T) {
		c, err := NewEtcdCluster(regressionConfig("http://localhost:1"), nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{}, 2)
		c.AddOnEventUp(func(*EtcdCluster) { <-c.Close(false); done <- struct{}{} })
		c.AddOnEventDown(func(*EtcdCluster) { <-c.Close(false); done <- struct{}{} })
		c.SetFlag(ClusterRunning, true)
		for i := 0; i < 2; i++ {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("state callback deadlocked in Close")
			}
		}
		closeRegressionCluster(t, c)
	})
	t.Run("checker", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v3/lease/grant":
				_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
			case "/v3/kv/range":
				_, _ = io.WriteString(w, `{"header":{"revision":"10"}}`)
			}
		}))
		defer server.Close()
		c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		actor := NewEtcdKeepalive(c, "/node")
		actor.SetChecker(func(string) bool { <-c.Close(false); close(done); return true })
		c.AddKeepalive(actor)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("checker callback deadlocked in Close")
		}
		closeRegressionCluster(t, c)
	})
	t.Run("prepared decoder", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `{}`)
		}))
		defer server.Close()
		c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
		if err != nil {
			t.Fatal(err)
		}
		req, err := c.CreateRequestKVGet(context.Background(), "k", "", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			_ = c.ExecuteRequest(req, func(decoder *json.Decoder) error {
				var value any
				if err := decoder.Decode(&value); err != nil {
					return err
				}
				<-c.Close(false)
				close(done)
				return nil
			})
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("decoder callback deadlocked in Close")
		}
		closeRegressionCluster(t, c)
	})
}

func TestPreparedRequestErrorsDoNotFailActorStartupStats(t *testing.T) {
	// Consumer request errors remain visible in totals but cannot consume the
	// control-plane consecutive-error budget used during actor startup.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "failure", http.StatusInternalServerError)
	}))
	defer server.Close()
	c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	if _, err := c.Range(context.Background(), "key", "", 0, 0); err == nil {
		t.Fatal("prepared request unexpectedly succeeded")
	}
	stats := c.GetStats()
	if stats.SumErrorRequests != 1 || stats.ContinueErrorRequests != 0 || stats.ContinueSuccessRequests != 0 {
		t.Fatalf("unexpected statistics: %+v", stats)
	}
}

func TestHTTPRedirectProxyAndDebugConfiguration(t *testing.T) {
	// Redirects use net/http's standard policy, a scheme-less proxy is treated
	// as HTTP, and debug mode emits transport events through the configured log.
	t.Run("redirect", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v3/kv/range" {
				http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
				return
			}
			if r.URL.Path == "/redirected" {
				_, _ = io.WriteString(w, `{"header":{"revision":"12"}}`)
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		c, err := NewEtcdCluster(regressionConfig(server.URL), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer closeRegressionCluster(t, c)
		response, err := c.Range(context.Background(), "key", "", 0, 0)
		if err != nil || response.Header.Revision != 12 {
			t.Fatalf("redirected range: %+v, %v", response, err)
		}
	})
	t.Run("proxy without scheme", func(t *testing.T) {
		cfg := regressionConfig("http://etcd.invalid")
		cfg.Http = &pb.AtappEtcdHttp{Proxy: "proxy.local:8080", ProxyUserName: "user", ProxyPassword: "pass"}
		client, err := newHTTPClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()
		transport := client.Transport.(*http.Transport)
		request := &http.Request{URL: &url.URL{Scheme: "http", Host: "etcd.invalid"}}
		proxy, err := transport.Proxy(request)
		if err != nil || proxy.Scheme != "http" || proxy.Host != "proxy.local:8080" || proxy.User.String() != "user:pass" {
			t.Fatalf("normalized proxy: %v, %v", proxy, err)
		}
	})
	t.Run("debug", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, `{}`) }))
		defer server.Close()
		cfg := regressionConfig(server.URL)
		cfg.Http = &pb.AtappEtcdHttp{Debug: true}
		c, err := NewEtcdCluster(cfg, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		defer closeRegressionCluster(t, c)
		var output bytes.Buffer
		logger := log.NewLogger(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}), &log.DefaultGetTime{})
		c.SetLogger(logger, slog.LevelDebug)
		if _, err := c.Range(context.Background(), "key", "", 0, 0); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(output.String(), "request written") {
			t.Fatalf("missing HTTP trace log: %s", output.String())
		}
	})
}

func TestOpenSSLCipherRulesAndStapledOCSP(t *testing.T) {
	// OpenSSL operators select, remove, permanently exclude, and reorder Go's
	// cipher suites. Signed OCSP Good/Revoked responses are checked offline.
	var config tls.Config
	if err := configureCiphers(&config, "DEFAULT:!AES256:+AES128:@STRENGTH", "TLS_AES_128_GCM_SHA256"); err != nil {
		t.Fatal(err)
	}
	if len(config.CipherSuites) == 0 {
		t.Fatal("default cipher expression selected nothing")
	}
	for i, id := range config.CipherSuites {
		if strings.Contains(tls.CipherSuiteName(id), "AES_256") || strings.Contains(tls.CipherSuiteName(id), "AES256") {
			t.Fatalf("excluded cipher retained: %s", tls.CipherSuiteName(id))
		}
		if i > 0 && cipherStrength(config.CipherSuites[i-1]) < cipherStrength(id) {
			t.Fatal("@STRENGTH did not sort ciphers")
		}
	}
	if err := configureCiphers(&tls.Config{}, "ALL:!ALL", ""); err == nil {
		t.Fatal("empty cipher selection reported success")
	}
	if err := configureCiphers(&tls.Config{}, "", "TLS_UNKNOWN"); err == nil {
		t.Fatal("unknown TLS 1.3 cipher reported success")
	}

	caPrivate, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caPublic := &caPrivate.PublicKey
	now := time.Now()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, caPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafPrivate, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafPublic := &leafPrivate.PublicKey
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, leafPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{ocsp.Good, ocsp.Revoked} {
		response, err := ocsp.CreateResponse(ca, leaf, ocsp.Response{Status: status, SerialNumber: leaf.SerialNumber, ThisUpdate: now, NextUpdate: now.Add(time.Hour)}, caPrivate)
		if err != nil {
			t.Fatal(err)
		}
		state := tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf, ca}, VerifiedChains: [][]*x509.Certificate{{leaf, ca}}, OCSPResponse: response}
		err = verifyStapledOCSP(state)
		if status == ocsp.Good && err != nil {
			t.Fatalf("good OCSP response rejected: %v", err)
		}
		if status == ocsp.Revoked && err == nil {
			t.Fatal("revoked OCSP response accepted")
		}
	}
	if err := verifyStapledOCSP(tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf, ca}, OCSPResponse: []byte("bad")}); err == nil {
		t.Fatal("malformed OCSP response accepted")
	}
}

func TestDirectConstructionDefaultsResetAndStartupDelay(t *testing.T) {
	// The zero value exposes C++ constructor defaults and Reset restores them.
	var cluster EtcdCluster
	if cluster.GetConfKeepaliveRetryTimes() != 8 || !cluster.GetConfEtcdMembersAutoUpdateHosts() || cluster.GetHTTPConnectTimeoutMs() != 5000 || cluster.GetConfKeepaliveInterval() != 5*time.Second {
		t.Fatal("direct construction defaults do not match the reference")
	}
	cluster.SetConfKeepaliveRetryTimes(0)
	if cluster.GetConfKeepaliveRetryTimes() != 0 {
		t.Fatal("explicit zero retry setting was not preserved")
	}
	cluster.Reset()
	if cluster.IsClosing() || cluster.GetConfKeepaliveRetryTimes() != 8 || len(cluster.GetConfHosts()) != 0 {
		t.Fatal("Reset did not restore defaults")
	}
	closeRegressionCluster(t, &cluster)
	for i := 0; i < 128; i++ {
		delay := watcherStartupDelay(WatchOptions{StartupDelayMin: 3 * time.Millisecond, StartupDelayMax: 7 * time.Millisecond})
		if delay < 3*time.Millisecond || delay >= 7*time.Millisecond {
			t.Fatalf("startup delay %s outside [min,max)", delay)
		}
	}
	if delay := watcherStartupDelay(WatchOptions{StartupDelayMin: 3 * time.Millisecond, StartupDelayMax: 3 * time.Millisecond}); delay != 3*time.Millisecond {
		t.Fatalf("fixed startup delay: %s", delay)
	}
}

func TestLeaseUnavailableResponseMarksClusterDown(t *testing.T) {
	// A well-formed keepalive response without a lease invalidates readiness.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v3/lease/grant":
			_, _ = io.WriteString(w, `{"ID":"100","TTL":"1"}`)
		case "/v3/lease/keepalive":
			_, _ = io.WriteString(w, `{"result":{"ID":"0","TTL":"0"}}`)
		}
	}))
	defer server.Close()
	c, err := NewEtcdCluster(regressionConfig(server.URL), server.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRegressionCluster(t, c)
	stopTicks := runRegressionTicks(c)
	defer stopTicks()
	down := make(chan struct{}, 1)
	c.AddOnEventDown(func(*EtcdCluster) { down <- struct{}{} })
	c.SetFlag(ClusterEnableLease, true)
	select {
	case <-down:
	case <-time.After(time.Second):
		t.Fatal("cluster did not report lost lease")
	}
}
