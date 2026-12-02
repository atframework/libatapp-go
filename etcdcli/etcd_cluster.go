package etcdcli

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	log "github.com/atframework/atframe-utils-go/log"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

type EtcdClusterStats struct{ SumCreateRequests, SumSuccessRequests, SumErrorRequests, ContinueErrorRequests, ContinueSuccessRequests uint64 }
type clusterListener struct {
	fn     func(*EtcdCluster)
	active atomic.Bool
}
type EtcdCluster struct {
	logger                                                   *log.Logger
	startupLevel, runtimeLevel                               slog.Level
	logMu                                                    sync.RWMutex
	up, down                                                 []*clusterListener
	mu                                                       sync.Mutex
	config                                                   atomic.Pointer[pb.AtappEtcd]
	ownedClient                                              bool
	client                                                   *http.Client
	hosts                                                    []string
	selected                                                 int
	token                                                    string
	lease                                                    int64
	running, ready, closing, shutdown, busy, previousTimeout bool
	nextMembers, nextAuth, nextLease, nextRetry              time.Time
	actors, retryActors                                      []*EtcdKeepalive
	enableLease                                              bool
	cancelLease                                              context.CancelFunc
	leaseEpoch                                               uint64
	watchers                                                 []*EtcdWatcher
	deletions                                                map[string]int
	ctx                                                      context.Context
	cancel                                                   context.CancelFunc
	jobs                                                     sync.WaitGroup
	closed                                                   chan struct{}
	closeErr                                                 error
	cancelRevoke                                             context.CancelFunc
	stats                                                    EtcdClusterStats
	keepaliveRetryTimes                                      uint64
}

func NewEtcdCluster(config *pb.AtappEtcd, client *http.Client) (*EtcdCluster, error) {
	if config == nil {
		config = &pb.AtappEtcd{}
	}
	owned := client == nil
	if owned {
		var err error
		client, err = newHTTPClient(config)
		if err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &EtcdCluster{keepaliveRetryTimes: 8, ownedClient: owned, client: client, hosts: slices.Clone(config.Hosts), deletions: make(map[string]int), ctx: ctx, cancel: cancel, closed: make(chan struct{})}
	c.config.Store(config.Clone())
	return c, nil
}
func newHTTPClient(conf *pb.AtappEtcd) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	dial := &net.Dialer{Timeout: conf.GetRequest().GetConnectTimeout().AsDuration(), KeepAlive: 30 * time.Second}
	if servers := conf.GetRequest().GetDnsServers(); servers != "" {
		addresses := strings.FieldsFunc(servers, func(r rune) bool { return r == ',' || r == ' ' })
		if len(addresses) == 0 {
			return nil, errors.New("empty etcd DNS server")
		}
		dial.Resolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var err error
			for _, addr := range addresses {
				if _, _, e := net.SplitHostPort(addr); e != nil {
					addr = net.JoinHostPort(addr, "53")
				}
				var conn net.Conn
				conn, err = (&net.Dialer{}).DialContext(ctx, network, addr)
				if err == nil {
					return conn, nil
				}
			}
			return nil, err
		}}
	}
	tr.DialContext = registryDialer(dial, conf.GetRequest().GetDnsCacheTimeout().AsDuration())
	h := conf.GetHttp()
	if raw := h.GetProxy(); raw != "" {
		proxy, err := url.Parse(raw)
		if err != nil || proxy.Host == "" {
			return nil, errors.New("invalid etcd proxy")
		}
		if h.GetProxyUserName() != "" {
			proxy.User = url.UserPassword(h.ProxyUserName, h.GetProxyPassword())
		}
		tr.Proxy = func(r *http.Request) (*url.URL, error) {
			host := strings.ToLower(r.URL.Hostname())
			for _, item := range strings.Split(h.GetNoProxy(), ",") {
				suffix := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(item), "."))
				if suffix == "*" || host == suffix || suffix != "" && strings.HasSuffix(host, "."+suffix) {
					return nil, nil
				}
			}
			return proxy, nil
		}
	}
	ssl := conf.GetSsl()
	tlsConf, err := registryTLS(ssl, false)
	if err != nil {
		return nil, err
	}
	tr.TLSClientConfig = tlsConf
	tr.ForceAttemptHTTP2 = ssl.GetEnableAlpn()
	// HTTPS proxies terminate their own TLS session before the target TLS handshake.
	if proxy, _ := url.Parse(h.GetProxy()); proxy != nil && strings.EqualFold(proxy.Scheme, "https") {
		proxyTLS, err := registryTLS(ssl, true)
		if err != nil {
			return nil, err
		}
		port := proxy.Port()
		if port == "" {
			port = "443"
		}
		proxyAddr := net.JoinHostPort(proxy.Hostname(), port)
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, duration(tr.TLSHandshakeTimeout, 10*time.Second))
			defer cancel()
			cfg := tlsConf.Clone()
			if strings.EqualFold(addr, proxyAddr) {
				cfg = proxyTLS.Clone()
				cfg.NextProtos = []string{"http/1.1"}
			}
			if cfg.ServerName == "" {
				cfg.ServerName, _, _ = net.SplitHostPort(addr)
			}
			raw, err := tr.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			conn := tls.Client(raw, cfg)
			if err := conn.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			return conn, nil
		}
	}
	return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}
func duration(v, fallback time.Duration) time.Duration {
	if v <= 0 {
		return fallback
	}
	return v
}
func (c *EtcdCluster) SetLogger(logger *log.Logger, startupLevel slog.Level, runtimeLevel ...slog.Level) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	c.logger, c.startupLevel, c.runtimeLevel = logger, startupLevel, startupLevel
	if len(runtimeLevel) > 0 {
		c.runtimeLevel = runtimeLevel[0]
	}
}
func (c *EtcdCluster) GetLogger() *log.Logger {
	c.logMu.RLock()
	defer c.logMu.RUnlock()
	return c.logger
}
func (c *EtcdCluster) logRequest(path string, ready, failed bool) {
	c.logMu.RLock()
	defer c.logMu.RUnlock()
	if c.logger == nil {
		return
	}
	threshold := c.startupLevel
	if ready {
		threshold = c.runtimeLevel
	}
	if failed {
		if slog.LevelError >= threshold {
			c.logger.LogError("etcd request failed", "rpc", path)
		}
	} else if slog.LevelDebug >= threshold {
		c.logger.LogDebug("etcd request completed", "rpc", path)
	}
}

func (c *EtcdCluster) AddOnEventUp(fn func(*EtcdCluster), triggerIfRunning ...bool) func() {
	return c.listenState(true, fn, triggerIfRunning)
}
func (c *EtcdCluster) AddOnEventDown(fn func(*EtcdCluster), triggerIfNotRunning ...bool) func() {
	return c.listenState(false, fn, triggerIfNotRunning)
}

func (c *EtcdCluster) listenState(up bool, fn func(*EtcdCluster), trigger []bool) func() {
	if fn == nil {
		return func() {}
	}
	listener := &clusterListener{fn: fn}
	listener.active.Store(true)
	c.mu.Lock()
	list := &c.down
	if up {
		list = &c.up
	}
	*list = append(*list, listener)
	notify := len(trigger) > 0 && trigger[0] && up == c.running
	c.mu.Unlock()
	if notify {
		fn(c)
	}
	return func() {
		if listener.active.Swap(false) {
			c.mu.Lock()
			*list = slices.DeleteFunc(*list, func(item *clusterListener) bool { return item == listener })
			c.mu.Unlock()
		}
	}
}
func (c *EtcdCluster) changeRunningLocked(running bool) []*clusterListener {
	if c.running == running || running && c.closing {
		return nil
	}
	c.running = running
	if running {
		return slices.Clone(c.up)
	}
	return slices.Clone(c.down)
}
func (c *EtcdCluster) notifyState(list []*clusterListener) {
	for _, s := range list {
		if s.active.Load() {
			s.fn(c)
		}
	}
}

func (c *EtcdCluster) GetHTTPTimeoutMs() int64 {
	req := c.config.Load().GetRequest()
	timeout := req.GetInitializationTimeout().AsDuration()
	if c.IsReady() {
		timeout = req.GetTimeout().AsDuration()
	}
	if timeout.Milliseconds() <= 0 {
		return 30000
	}
	return timeout.Milliseconds()
}
func (c *EtcdCluster) GetHTTPConnectTimeoutMs() int64 {
	return c.config.Load().GetRequest().GetConnectTimeout().AsDuration().Milliseconds()
}
func (c *EtcdCluster) GetKeepaliveLease() int64 { return c.GetLease() }
func (c *EtcdCluster) IsAvailable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closing && len(c.hosts) > 0 && c.hosts[c.selected] != "" && (c.config.Load().GetAuthorization() == "" || c.token != "")
}
func (c *EtcdCluster) GetLease() int64            { c.mu.Lock(); defer c.mu.Unlock(); return c.lease }
func (c *EtcdCluster) GetStats() EtcdClusterStats { c.mu.Lock(); defer c.mu.Unlock(); return c.stats }
func (c *EtcdCluster) IsReady() bool              { c.mu.Lock(); defer c.mu.Unlock(); return c.ready }
func (c *EtcdCluster) IsRunning() bool            { c.mu.Lock(); defer c.mu.Unlock(); return c.running }
func (c *EtcdCluster) GetSelectedHost() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.hosts) == 0 {
		return ""
	}
	return c.hosts[c.selected]
}
func (c *EtcdCluster) GetAvailableHosts() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.hosts)
}
func (c *EtcdCluster) newRequest(ctx context.Context, path string, input any, revoke bool) (*http.Request, error) {
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing && !revoke {
		return nil, errors.New("etcd cluster is closing")
	}
	if len(c.hosts) == 0 {
		return nil, errors.New("etcd hosts are empty")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.hosts[c.selected], "/")+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if c.previousTimeout {
		c.previousTimeout = false
		req.Close = true
	}
	c.stats.SumCreateRequests++
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", c.token)
	}
	if ua := c.config.Load().GetHttp().GetUserAgent(); ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	return req, nil
}

func (c *EtcdCluster) request(ctx context.Context, path string, input any, read func(*json.Decoder) error) error {
	revoke := path == "/v3/kv/lease/revoke"
	req, err := c.newRequest(ctx, path, input, revoke)
	if err != nil {
		return err
	}
	return c.do(req, read, revoke)
}

// ExecuteRequest delivers a prepared request and closes its response body after read returns.
func (c *EtcdCluster) ExecuteRequest(req *http.Request, read func(*json.Decoder) error) error {
	if req == nil {
		return errors.New("nil etcd request")
	}
	if _, ok := req.Context().Deadline(); !ok {
		ctx, cancel := context.WithTimeout(req.Context(), time.Duration(c.GetHTTPTimeoutMs())*time.Millisecond)
		defer cancel()
		req = req.WithContext(ctx)
	}
	return c.do(req, read, false)
}

func (c *EtcdCluster) do(req *http.Request, read func(*json.Decoder) error, revoke bool) (err error) {
	c.mu.Lock()
	if c.closing && !revoke {
		c.mu.Unlock()
		return errors.New("etcd cluster is closing")
	}
	client := c.client
	if !revoke {
		c.jobs.Add(1)
	}
	c.mu.Unlock()
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	if !revoke {
		defer c.jobs.Done()
		stop := context.AfterFunc(c.ctx, cancel)
		defer stop()
	}
	req = req.WithContext(ctx)
	token := req.Header.Get("Authorization")
	path := req.URL.Path
	defer func() {
		c.mu.Lock()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				c.previousTimeout = true
			}
			c.stats.SumErrorRequests++
			c.stats.ContinueErrorRequests++
			c.stats.ContinueSuccessRequests = 0
		} else {
			c.stats.SumSuccessRequests++
			c.stats.ContinueErrorRequests = 0
			c.stats.ContinueSuccessRequests++
		}
		ready := c.ready
		c.mu.Unlock()
		c.logRequest(path, ready, err != nil)
	}()
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			c.mu.Lock()
			if len(c.hosts) > 0 && strings.TrimRight(c.hosts[c.selected], "/")+path == req.URL.String() {
				c.selected = (c.selected + 1) % len(c.hosts)
			}
			c.mu.Unlock()
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 16384))
		var e struct {
			Code  int
			Error json.RawMessage
		}
		_ = json.Unmarshal(body, &e)
		var nested struct{ Code int }
		_ = json.Unmarshal(e.Error, &nested)
		if resp.StatusCode == 401 || e.Code == 16 || nested.Code == 16 || ((resp.StatusCode == 400 || resp.StatusCode == 412) && bytes.Contains(body, []byte("authenticat"))) {
			c.mu.Lock()
			if token == c.token {
				c.token = ""
			}
			c.mu.Unlock()
		}
		return fmt.Errorf("etcd %s returned HTTP %d", path, resp.StatusCode)
	}
	if read == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	return read(json.NewDecoder(resp.Body))
}
func (c *EtcdCluster) call(ctx context.Context, path string, input, output any) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.GetHTTPTimeoutMs())*time.Millisecond)
	defer cancel()
	return c.request(ctx, path, input, func(d *json.Decoder) error { return d.Decode(output) })
}

type RangeResponse struct {
	Header EtcdResponseHeader
	KVs    []EtcdKeyValue
}

func (c *EtcdCluster) CreateRequestKVGet(ctx context.Context, key, end string, limit, revision int64) (*http.Request, error) {
	b := PackKeyRange(key, end)
	b["limit"] = limit
	b["revision"] = revision
	return c.newRequest(ctx, "/v3/kv/range", b, false)
}
func (c *EtcdCluster) Range(ctx context.Context, key, end string, limit, revision int64) (res RangeResponse, err error) {
	req, err := c.CreateRequestKVGet(ctx, key, end, limit, revision)
	if err == nil {
		err = c.ExecuteRequest(req, func(d *json.Decoder) error { return d.Decode(&res) })
	}
	return
}
func (c *EtcdCluster) putRequest(ctx context.Context, key string, value []byte, lease int64, prev, ignoreValue, ignoreLease bool) (*http.Request, error) {
	if value == nil {
		value = []byte{}
	}
	b := map[string]any{"key": []byte(key), "value": value, "prev_kv": prev, "ignore_value": ignoreValue, "ignore_lease": ignoreLease}
	if lease != 0 {
		b["lease"] = lease
	}
	return c.newRequest(ctx, "/v3/kv/put", b, false)
}
func (c *EtcdCluster) CreateRequestKVSet(ctx context.Context, key string, value []byte, assignLease, prev, ignoreValue, ignoreLease bool) (*http.Request, error) {
	var lease int64
	if assignLease {
		lease = c.GetLease()
		if lease == 0 {
			return nil, errors.New("etcd lease unavailable")
		}
	}
	return c.putRequest(ctx, key, value, lease, prev, ignoreValue, ignoreLease)
}
func (c *EtcdCluster) Put(ctx context.Context, key string, value []byte, lease int64, prev, ignoreValue, ignoreLease bool) error {
	req, err := c.putRequest(ctx, key, value, lease, prev, ignoreValue, ignoreLease)
	if err != nil {
		return err
	}
	return c.ExecuteRequest(req, nil)
}
func (c *EtcdCluster) CreateRequestKVDel(ctx context.Context, key, end string, prev bool) (*http.Request, error) {
	b := PackKeyRange(key, end)
	b["prev_kv"] = prev
	return c.newRequest(ctx, "/v3/kv/deleterange", b, false)
}
func (c *EtcdCluster) Delete(ctx context.Context, key, end string, prev bool) error {
	req, err := c.CreateRequestKVDel(ctx, key, end, prev)
	if err != nil {
		return err
	}
	return c.ExecuteRequest(req, nil)
}
func (c *EtcdCluster) CreateRequestWatch(ctx context.Context, key, end string, revision int64, prev, progress bool) (*http.Request, error) {
	b := PackKeyRange(key, end)
	if revision != 0 {
		b["start_revision"] = revision
	}
	b["prev_kv"] = prev
	b["progress_notify"] = progress
	req, err := c.newRequest(ctx, "/v3/watch", map[string]any{"create_request": b}, false)
	if req != nil {
		req.Close = true
	}
	return req, err
}

func (c *EtcdCluster) Tick() int {
	c.mu.Lock()
	if len(c.hosts) == 0 || c.closing || c.busy || time.Now().Before(c.nextRetry) {
		c.mu.Unlock()
		return 0
	}
	c.busy = true
	c.jobs.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.jobs.Done()
		err := c.step(c.ctx)
		c.mu.Lock()
		c.busy = false
		if err != nil {
			c.nextRetry = time.Now().Add(duration(c.config.Load().GetKeepalive().GetRetryInterval().AsDuration(), 3*time.Second))
		}
		c.mu.Unlock()
	}()
	return 1
}
func (c *EtcdCluster) step(ctx context.Context) error {
	now := time.Now()
	c.mu.Lock()
	token := c.token
	cfg := c.config.Load()
	c.mu.Unlock()
	name, password, _ := strings.Cut(cfg.Authorization, ":")
	if name != "" && token == "" {
		var r struct{ Token string }
		if err := c.call(ctx, "/v3/auth/authenticate", map[string]string{"name": name, "password": password}, &r); err != nil {
			return err
		}
		if r.Token == "" {
			return errors.New("empty etcd token")
		}
		c.mu.Lock()
		if cfg.Authorization == c.config.Load().Authorization {
			c.token = r.Token
		}
		c.mu.Unlock()
		c.nextAuth = now.Add(2 * time.Minute)
	}
	if name != "" && !now.Before(c.nextAuth) {
		if err := c.call(ctx, "/v3/auth/user/get", map[string]string{"name": name}, &struct{}{}); err != nil {
			return err
		}
		c.nextAuth = now.Add(2 * time.Minute)
	}
	if c.config.Load().GetCluster().GetAutoUpdate() && !now.Before(c.nextMembers) {
		var r struct {
			Members []struct{ ClientURLs []string }
		}
		if err := c.call(ctx, "/v3/cluster/member/list", struct{}{}, &r); err != nil {
			c.nextMembers = now.Add(duration(c.config.Load().GetCluster().GetRetryInterval().AsDuration(), time.Minute))
			return err
		}
		var hosts []string
		for _, member := range r.Members {
			for _, h := range member.ClientURLs {
				if h != "" && !slices.Contains(hosts, h) {
					hosts = append(hosts, h)
				}
			}
		}
		if len(hosts) > 0 {
			c.mu.Lock()
			if slices.Equal(cfg.Hosts, c.config.Load().Hosts) && len(c.hosts) > 0 {
				idx := slices.Index(hosts, c.hosts[c.selected])
				c.hosts = hosts
				c.selected = max(0, idx)
			}
			c.mu.Unlock()
		}
		c.nextMembers = now.Add(duration(c.config.Load().GetCluster().GetUpdateInterval().AsDuration(), 5*time.Minute))
	}
	c.mu.Lock()
	actors := slices.Clone(c.actors)
	lease := c.lease
	previousLease := lease
	enableLease := c.enableLease
	c.mu.Unlock()
	if enableLease && (lease == 0 || !now.Before(c.nextLease)) {
		var r struct {
			ID, TTL json.Number
			Result  *struct{ ID, TTL json.Number }
		}
		path := "/v3/lease/keepalive"
		b := map[string]int64{"ID": lease}
		if lease == 0 {
			path = "/v3/lease/grant"
			b["TTL"] = max(1, int64(duration(c.config.Load().GetKeepalive().GetTimeout().AsDuration(), 16*time.Second)/time.Second))
		}
		c.mu.Lock()
		if !c.enableLease || c.closing {
			c.mu.Unlock()
			return nil
		}
		leaseCtx, cancel := context.WithCancel(ctx)
		epoch := c.leaseEpoch
		c.cancelLease = cancel
		c.mu.Unlock()
		err := c.call(leaseCtx, path, b, &r)
		cancel()
		c.mu.Lock()
		c.cancelLease = nil
		if epoch != c.leaseEpoch {
			c.mu.Unlock()
			return nil
		}
		if err != nil {
			c.mu.Unlock()
			return err
		}
		if r.Result != nil {
			r.ID, r.TTL = r.Result.ID, r.Result.TTL
		}
		id, e := signed(r.ID)
		ttl, te := signed(r.TTL)
		if e != nil || te != nil || ttl <= 0 || id == 0 {
			c.lease = 0
			listeners := c.changeRunningLocked(false)
			c.ready = false
			c.mu.Unlock()
			c.notifyState(listeners)
			return errors.New("etcd lease unavailable")
		}
		lease = id
		c.lease = id
		c.mu.Unlock()
		c.nextLease = now.Add(duration(c.config.Load().GetKeepalive().GetTtl().AsDuration(), 5*time.Second))
	}
	c.mu.Lock()
	listeners := c.changeRunningLocked(true)
	watchers := slices.Clone(c.watchers)
	var retry []*EtcdKeepalive
	if lease != 0 {
		if previousLease == lease {
			retry = c.retryActors
		}
		c.retryActors = nil
	}
	c.mu.Unlock()
	for _, a := range retry {
		a.ResetValueChanged()
	}
	c.notifyState(listeners)
	for _, w := range watchers {
		w.start(c)
	}
	var actorErr error
	all := slices.Clone(actors)
	for _, a := range retry {
		if !slices.Contains(actors, a) {
			all = append(all, a)
		}
	}
	for _, a := range all {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := a.refresh(ctx, c, lease); err != nil {
			if actorErr == nil {
				actorErr = err
			}
		}
	}
	c.mu.Lock()
	c.ready = !c.closing && actorErr == nil && slices.Equal(c.actors, actors)
	pending := make(map[string]int, len(c.deletions))
	for k, v := range c.deletions {
		pending[k] = v
	}
	c.mu.Unlock()
	for path, tries := range pending {
		c.mu.Lock()
		_, active := c.deletions[path]
		c.mu.Unlock()
		if !active {
			continue
		}
		err := c.Delete(ctx, path, "+1", false)
		c.mu.Lock()
		if _, ok := c.deletions[path]; ok {
			if err == nil || uint64(tries+1) >= c.keepaliveRetryTimes {
				delete(c.deletions, path)
			} else {
				c.deletions[path] = tries + 1
			}
		}
		c.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return actorErr
}

// Close cancels streams immediately. The channel closes after all requests and optional revoke finish.
func (c *EtcdCluster) Close(revoke bool) <-chan struct{} {
	c.mu.Lock()
	if c.shutdown {
		c.mu.Unlock()
		return c.closed
	}
	c.shutdown, c.closing = true, true
	listeners := c.changeRunningLocked(false)
	c.ready = false
	c.cancel()
	for _, a := range c.actors {
		a.Close(false)
	}
	for _, w := range c.watchers {
		w.Close()
	}
	clear(c.deletions)
	revokeCtx, cancelRevoke := context.WithCancel(context.Background())
	c.cancelRevoke = cancelRevoke
	c.mu.Unlock()
	go func() {
		defer cancelRevoke()
		c.jobs.Wait()
		if lease := c.GetLease(); revoke && lease != 0 {
			c.closeErr = c.call(revokeCtx, "/v3/kv/lease/revoke", map[string]int64{"ID": lease}, &struct{}{})
		}
		if c.ownedClient {
			c.client.CloseIdleConnections()
		}
		c.mu.Lock()
		c.lease = 0
		c.running = false
		c.ready = false
		c.actors = nil
		c.retryActors = nil
		c.watchers = nil
		c.up, c.down = nil, nil
		c.mu.Unlock()
		close(c.closed)
	}()
	c.notifyState(listeners)
	return c.closed
}

// Abort cancels an outstanding revoke when the application's stop deadline expires.
func (c *EtcdCluster) Abort() {
	c.Close(false)
	c.mu.Lock()
	cancel := c.cancelRevoke
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Reload updates the primary registry's transport without discarding its actors or lease.
func (c *EtcdCluster) Reload(config *pb.AtappEtcd) error {
	if len(config.GetHosts()) == 0 {
		return errors.New("etcd hosts are empty")
	}
	var client *http.Client
	if c.ownedClient {
		var err error
		client, err = newHTTPClient(config)
		if err != nil {
			return err
		}
	}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return errors.New("etcd cluster is closing")
	}
	oldConfig := c.config.Load()
	if !slices.Equal(oldConfig.Hosts, config.Hosts) {
		var selected string
		if len(c.hosts) > 0 {
			selected = c.hosts[c.selected]
		}
		c.hosts = slices.Clone(config.Hosts)
		c.selected = max(0, slices.Index(c.hosts, selected))
	}
	if oldConfig.Authorization != config.Authorization {
		c.token = ""
	}
	oldClient := c.client
	if client != nil {
		c.client = client
	}
	c.config.Store(config.Clone())
	c.mu.Unlock()
	if client != nil {
		oldClient.CloseIdleConnections()
	}
	return nil
}
func (c *EtcdCluster) IsClosing() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.closing }
func (c *EtcdCluster) GetCloseError() error {
	select {
	case <-c.closed:
		return c.closeErr
	default:
		return nil
	}
}
