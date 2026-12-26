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
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	defaultDNSPort     = "53"
	defaultHTTPSPort   = "443"
	defaultProxyPrefix = "http://"
	httpsScheme        = "https"
	alpnHTTP11         = "http/1.1"
	noProxyAll         = "*"
	logFieldRPC        = "rpc"
)

const (
	defaultTCPKeepalive         = 30 * time.Second
	fallbackTLSHandshakeTimeout = 10 * time.Second
	fallbackHTTPTimeout         = 30 * time.Second
	maxHTTPErrorBodyBytes       = 16 << 10
	authRefreshInterval         = 2 * time.Minute
	authRetryInterval           = 3 * time.Second
	minLeaseTTLSeconds          = 1
)

type EtcdClusterStats struct{ SumCreateRequests, SumSuccessRequests, SumErrorRequests, ContinueErrorRequests, ContinueSuccessRequests uint64 }

type controlRequestContextKey struct{}

type clusterListener struct {
	fn     func(*EtcdCluster)
	active atomic.Bool
}
type EtcdCluster struct {
	logger                                             *log.Logger
	startupLevel, runtimeLevel                         slog.Level
	logMu                                              sync.RWMutex
	up, down                                           []*clusterListener
	mu                                                 sync.Mutex
	config                                             atomic.Pointer[pb.AtappEtcd]
	ownedClient                                        bool
	client                                             *http.Client
	hosts                                              []string
	selected                                           int
	token                                              string
	lease                                              int64
	running, ready, closing, shutdown, previousTimeout bool
	initialized                                        bool
	memberBusy, authBusy, leaseBusy                    bool
	nextMembers, nextAuth, nextLease                   time.Time
	actors, retryActors                                []*EtcdKeepalive
	pendingActors                                      map[*EtcdKeepalive]struct{}
	actorPaths                                         map[string]int
	enableLease                                        bool
	cancelLease                                        context.CancelFunc
	leaseEpoch                                         uint64
	watchers                                           []*EtcdWatcher
	pendingWatchers                                    map[*EtcdWatcher]struct{}
	deletions                                          map[string]int
	deleting                                           map[string]bool
	ctx                                                context.Context
	cancel                                             context.CancelFunc
	jobs                                               sync.WaitGroup
	callbacks                                          atomic.Int32
	resetDone                                          chan struct{}
	closed, workersDone                                chan struct{}
	closeErr                                           error
	cancelRevoke                                       context.CancelFunc
	stats                                              EtcdClusterStats
	keepaliveRetryTimes                                uint64
}

func defaultEtcdConfig() *pb.AtappEtcd {
	return &pb.AtappEtcd{
		Cluster: &pb.AtappEtcdCluster{
			AutoUpdate:     true,
			UpdateInterval: durationpb.New(defaultMemberUpdateInterval),
			RetryInterval:  durationpb.New(defaultMemberRetryInterval),
		},
		Keepalive: &pb.AtappEtcdKeepalive{
			Timeout:       durationpb.New(defaultLeaseTimeout),
			Ttl:           durationpb.New(defaultLeaseRefreshInterval),
			RetryInterval: durationpb.New(defaultRegistrationRetryInterval),
		},
		Request: &pb.AtappEtcdRequest{
			Timeout:               durationpb.New(defaultRequestTimeout),
			InitializationTimeout: durationpb.New(defaultInitRequestTimeout),
			ConnectTimeout:        durationpb.New(defaultConnectTimeout),
		},
		Ssl: &pb.AtappEtcdSsl{EnableAlpn: true},
	}
}

func normalizeEtcdConfig(config *pb.AtappEtcd) *pb.AtappEtcd {
	if config == nil {
		return defaultEtcdConfig()
	}
	cfg := config.Clone()
	defaults := defaultEtcdConfig()
	if cfg.Cluster == nil {
		cfg.Cluster = defaults.Cluster
	} else {
		if cfg.Cluster.UpdateInterval == nil {
			cfg.Cluster.UpdateInterval = defaults.Cluster.UpdateInterval
		}
		if cfg.Cluster.RetryInterval == nil {
			cfg.Cluster.RetryInterval = defaults.Cluster.RetryInterval
		}
	}
	if cfg.Keepalive == nil {
		cfg.Keepalive = defaults.Keepalive
	} else {
		if cfg.Keepalive.Timeout == nil {
			cfg.Keepalive.Timeout = defaults.Keepalive.Timeout
		}
		if cfg.Keepalive.Ttl == nil {
			cfg.Keepalive.Ttl = defaults.Keepalive.Ttl
		}
		if cfg.Keepalive.RetryInterval == nil {
			cfg.Keepalive.RetryInterval = defaults.Keepalive.RetryInterval
		}
	}
	if cfg.Request == nil {
		cfg.Request = defaults.Request
	} else {
		if cfg.Request.Timeout == nil {
			cfg.Request.Timeout = defaults.Request.Timeout
		}
		if cfg.Request.InitializationTimeout == nil {
			cfg.Request.InitializationTimeout = defaults.Request.InitializationTimeout
		}
		if cfg.Request.ConnectTimeout == nil {
			cfg.Request.ConnectTimeout = defaults.Request.ConnectTimeout
		}
	}
	if cfg.Ssl == nil {
		cfg.Ssl = defaults.Ssl
	}
	return cfg
}

func (c *EtcdCluster) configSnapshot() *pb.AtappEtcd {
	if cfg := c.config.Load(); cfg != nil {
		return cfg
	}
	return defaultEtcdConfig()
}

// initLocked also makes the zero value useful for configuration and shutdown.
func (c *EtcdCluster) initLocked() {
	if c.initialized {
		return
	}
	c.initialized = true
	cfg := normalizeEtcdConfig(c.config.Load())
	c.config.Store(cfg)
	c.hosts = slices.Clone(cfg.Hosts)
	if len(c.hosts) > 1 {
		c.selected = rand.IntN(len(c.hosts))
	}
	c.deletions = make(map[string]int)
	c.deleting = make(map[string]bool)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.closed = make(chan struct{})
	c.workersDone = make(chan struct{})
	c.keepaliveRetryTimes = defaultRegistrationRetryCount
	if c.client == nil {
		c.client = http.DefaultClient
	}
}

func NewEtcdCluster(config *pb.AtappEtcd, client *http.Client) (*EtcdCluster, error) {
	config = normalizeEtcdConfig(config)
	owned := client == nil
	if owned {
		var err error
		client, err = newHTTPClient(config)
		if err != nil {
			return nil, err
		}
	}
	c := &EtcdCluster{ownedClient: owned, client: client}
	c.mu.Lock()
	c.initLocked()
	c.config.Store(config)
	c.hosts = slices.Clone(config.Hosts)
	if len(c.hosts) > 1 {
		c.selected = rand.IntN(len(c.hosts))
	}
	c.mu.Unlock()
	return c, nil
}
func newHTTPClient(conf *pb.AtappEtcd) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	dial := &net.Dialer{Timeout: conf.GetRequest().GetConnectTimeout().AsDuration(), KeepAlive: defaultTCPKeepalive}
	if servers := conf.GetRequest().GetDnsServers(); servers != "" {
		addresses := strings.FieldsFunc(servers, func(r rune) bool { return r == ',' || r == ' ' })
		if len(addresses) == 0 {
			return nil, errors.New("empty etcd DNS server")
		}
		dial.Resolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var err error
			for _, addr := range addresses {
				if _, _, e := net.SplitHostPort(addr); e != nil {
					addr = net.JoinHostPort(addr, defaultDNSPort)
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
	proxyRaw := h.GetProxy()
	if proxyRaw != "" && !strings.Contains(proxyRaw, "://") {
		proxyRaw = defaultProxyPrefix + proxyRaw
	}
	if proxyRaw != "" {
		proxy, err := url.Parse(proxyRaw)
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
				if suffix == noProxyAll || host == suffix || suffix != "" && strings.HasSuffix(host, "."+suffix) {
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
	if proxy, _ := url.Parse(proxyRaw); proxy != nil && strings.EqualFold(proxy.Scheme, httpsScheme) {
		proxyTLS, err := registryTLS(ssl, true)
		if err != nil {
			return nil, err
		}
		port := proxy.Port()
		if port == "" {
			port = defaultHTTPSPort
		}
		proxyAddr := net.JoinHostPort(proxy.Hostname(), port)
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, duration(tr.TLSHandshakeTimeout, fallbackTLSHandshakeTimeout))
			defer cancel()
			cfg := tlsConf.Clone()
			if strings.EqualFold(addr, proxyAddr) {
				cfg = proxyTLS.Clone()
				cfg.NextProtos = []string{alpnHTTP11}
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
	return &http.Client{Transport: tr}, nil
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
			c.logger.LogError("etcd request failed", logFieldRPC, path)
		}
	} else if slog.LevelDebug >= threshold {
		c.logger.LogDebug("etcd request completed", logFieldRPC, path)
	}
}

func (c *EtcdCluster) traceRequest(ctx context.Context, req *http.Request) *http.Request {
	if !c.configSnapshot().GetHttp().GetDebug() {
		return req
	}
	trace := &httptrace.ClientTrace{
		GotConn:              func(httptrace.GotConnInfo) { c.logRequest(req.URL.Path, c.IsReady(), false) },
		DNSStart:             func(info httptrace.DNSStartInfo) { c.logRequest("dns start "+info.Host, c.IsReady(), false) },
		DNSDone:              func(info httptrace.DNSDoneInfo) { c.logRequest("dns done", c.IsReady(), info.Err != nil) },
		ConnectStart:         func(_, addr string) { c.logRequest("connect start "+addr, c.IsReady(), false) },
		ConnectDone:          func(_, addr string, err error) { c.logRequest("connect done "+addr, c.IsReady(), err != nil) },
		TLSHandshakeStart:    func() { c.logRequest("TLS handshake start", c.IsReady(), false) },
		TLSHandshakeDone:     func(_ tls.ConnectionState, err error) { c.logRequest("TLS handshake done", c.IsReady(), err != nil) },
		WroteRequest:         func(info httptrace.WroteRequestInfo) { c.logRequest("request written", c.IsReady(), info.Err != nil) },
		GotFirstResponseByte: func() { c.logRequest("first response byte", c.IsReady(), false) },
	}
	return req.WithContext(httptrace.WithClientTrace(ctx, trace))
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
	list := c.down
	if running {
		list = c.up
	}
	// Reserve the job before releasing mu so Close cannot miss a pending notification.
	if len(list) != 0 {
		c.jobs.Add(1)
	}
	return slices.Clone(list)
}

// A callback running on a cluster job cannot wait for that job to finish.
func (c *EtcdCluster) enterCallback() func() {
	c.callbacks.Add(1)
	return func() { c.callbacks.Add(-1) }
}

func (c *EtcdCluster) notifyState(list []*clusterListener) {
	if len(list) == 0 {
		return
	}
	defer c.jobs.Done()
	defer c.enterCallback()()
	for _, s := range list {
		if s.active.Load() {
			s.fn(c)
		}
	}
}

func (c *EtcdCluster) GetHTTPTimeoutMs() int64 {
	req := c.configSnapshot().GetRequest()
	timeout := req.GetInitializationTimeout().AsDuration()
	if c.IsReady() {
		timeout = req.GetTimeout().AsDuration()
	}
	if timeout.Milliseconds() <= 0 {
		return fallbackHTTPTimeout.Milliseconds()
	}
	return timeout.Milliseconds()
}
func (c *EtcdCluster) GetHTTPConnectTimeoutMs() int64 {
	return c.configSnapshot().GetRequest().GetConnectTimeout().AsDuration().Milliseconds()
}
func (c *EtcdCluster) GetKeepaliveLease() int64 { return c.GetLease() }
func (c *EtcdCluster) IsAvailable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closing && len(c.hosts) > 0 && c.selected < len(c.hosts) && c.hosts[c.selected] != "" && (c.configSnapshot().GetAuthorization() == "" || c.token != "")
}
func (c *EtcdCluster) GetLease() int64            { c.mu.Lock(); defer c.mu.Unlock(); return c.lease }
func (c *EtcdCluster) GetStats() EtcdClusterStats { c.mu.Lock(); defer c.mu.Unlock(); return c.stats }
func (c *EtcdCluster) IsReady() bool              { c.mu.Lock(); defer c.mu.Unlock(); return c.ready }
func (c *EtcdCluster) IsRunning() bool            { c.mu.Lock(); defer c.mu.Unlock(); return c.running }
func (c *EtcdCluster) GetSelectedHost() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.hosts) == 0 || c.selected >= len(c.hosts) {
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
	c.initLocked()
	if c.closing && !revoke {
		return nil, errors.New("etcd cluster is closing")
	}
	hosts := c.hosts
	if len(hosts) == 0 && path == apiMemberList {
		hosts = c.configSnapshot().Hosts
	}
	if len(hosts) == 0 {
		return nil, errors.New("etcd hosts are empty")
	}
	selected := c.selected
	if selected >= len(hosts) {
		selected = 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(hosts[selected], "/")+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if c.previousTimeout {
		c.previousTimeout = false
		req.Close = true
	}
	c.stats.SumCreateRequests++
	req.Header.Set(headerContentType, contentTypeJSON)
	if c.token != "" {
		req.Header.Set(headerAuthorization, c.token)
	}
	if ua := c.configSnapshot().GetHttp().GetUserAgent(); ua != "" {
		req.Header.Set(headerUserAgent, ua)
	}
	return c.traceRequest(ctx, req), nil
}

func (c *EtcdCluster) request(ctx context.Context, path string, input any, read func(*json.Decoder) error) error {
	revoke := path == apiLeaseRevoke
	req, err := c.newRequest(ctx, path, input, revoke)
	if err != nil {
		return err
	}
	return c.do(req, read, revoke)
}

// ExecuteRequest delivers a prepared request and closes its response body after read returns.
func (c *EtcdCluster) ExecuteRequest(req *http.Request, read func(*json.Decoder) error) error {
	if read == nil {
		return c.executeRequest(req, nil)
	}
	return c.executeRequest(req, func(decoder *json.Decoder) error {
		defer c.enterCallback()()
		return read(decoder)
	})
}

func (c *EtcdCluster) executeRequest(req *http.Request, read func(*json.Decoder) error) error {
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
	c.initLocked()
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
	token := req.Header.Get(headerAuthorization)
	path := req.URL.Path
	control := req.Context().Value(controlRequestContextKey{}) != nil
	defer func() {
		c.mu.Lock()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				c.previousTimeout = true
			}
			c.stats.SumErrorRequests++
			if control {
				c.stats.ContinueErrorRequests++
				c.stats.ContinueSuccessRequests = 0
			}
		} else {
			c.stats.SumSuccessRequests++
			if control {
				c.stats.ContinueErrorRequests = 0
				c.stats.ContinueSuccessRequests++
			}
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
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		var e struct {
			Code  int
			Error json.RawMessage
		}
		_ = json.Unmarshal(body, &e)
		var nested struct{ Code int }
		_ = json.Unmarshal(e.Error, &nested)
		if resp.StatusCode == http.StatusUnauthorized || e.Code == grpcCodeUnauthenticated || nested.Code == grpcCodeUnauthenticated ||
			((resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusPreconditionFailed) &&
				bytes.Contains(body, []byte(authErrorFragment))) {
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
	ctx = context.WithValue(ctx, controlRequestContextKey{}, struct{}{})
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
	b[fieldLimit] = limit
	b[fieldRevision] = revision
	return c.newRequest(ctx, apiKVRange, b, false)
}
func (c *EtcdCluster) Range(ctx context.Context, key, end string, limit, revision int64) (res RangeResponse, err error) {
	req, err := c.CreateRequestKVGet(ctx, key, end, limit, revision)
	if err == nil {
		err = c.executeRequest(req, func(d *json.Decoder) error { return d.Decode(&res) })
	}
	return
}
func (c *EtcdCluster) putRequest(ctx context.Context, key string, value []byte, lease int64, prev, ignoreValue, ignoreLease bool) (*http.Request, error) {
	if value == nil {
		value = []byte{}
	}
	b := map[string]any{fieldKey: []byte(key), fieldValue: value, fieldPrevKV: prev, fieldIgnoreValue: ignoreValue, fieldIgnoreLease: ignoreLease}
	if lease != 0 {
		b[fieldLease] = lease
	}
	return c.newRequest(ctx, apiKVPut, b, false)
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
	b[fieldPrevKV] = prev
	return c.newRequest(ctx, apiKVDeleteRange, b, false)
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
		b[fieldStartRevision] = revision
	}
	b[fieldPrevKV] = prev
	b[fieldProgressNotify] = progress
	req, err := c.newRequest(ctx, apiWatch, map[string]any{fieldCreateRequest: b}, false)
	if req != nil {
		req.Close = true
	}
	return req, err
}

func (c *EtcdCluster) Tick() int {
	c.mu.Lock()
	c.initLocked()
	if c.closing {
		c.mu.Unlock()
		return 0
	}
	cfg := c.configSnapshot()
	memberDue := cfg.GetCluster().GetAutoUpdate() && (len(c.hosts) > 0 || len(cfg.Hosts) > 0)
	c.mu.Unlock()

	now := time.Now()
	started := 0
	if memberDue {
		started += c.startMemberUpdate(now)
	}
	started += c.startAuthentication(now)
	if !c.IsAvailable() {
		return started
	}
	c.mu.Lock()
	enableLease, lease := c.enableLease, c.lease
	c.mu.Unlock()
	if enableLease {
		started += c.startLease(now)
		if lease != 0 {
			c.activate(false)
		}
	} else {
		c.activate(false)
	}
	started += c.startDeletions()
	return started
}

func (c *EtcdCluster) startMemberUpdate(now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || c.memberBusy || now.Before(c.nextMembers) {
		return 0
	}
	c.memberBusy = true
	c.nextMembers = now.Add(c.GetConfEtcdMembersUpdateInterval())
	c.jobs.Add(1)
	go func() {
		defer c.jobs.Done()
		err := c.updateMembers(c.ctx)
		c.mu.Lock()
		c.memberBusy = false
		if err != nil {
			c.nextMembers = time.Now().Add(c.GetConfEtcdMembersRetryInterval())
		}
		c.mu.Unlock()
	}()
	return 1
}

func (c *EtcdCluster) clearMemberHosts(cfg *pb.AtappEtcd) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slices.Equal(cfg.Hosts, c.configSnapshot().Hosts) {
		// Member data is untrusted, but explicitly configured hosts remain a
		// usable bootstrap fallback. Never retain dynamically discovered hosts
		// after a malformed member response.
		c.hosts = slices.Clone(cfg.Hosts)
		if len(c.hosts) > 1 {
			c.selected = rand.IntN(len(c.hosts))
		} else {
			c.selected = 0
		}
		c.ready = false
	}
}

var errInvalidMemberResponse = errors.New("invalid etcd member list response")

type memberListResponse struct{ hosts []string }

func (r *memberListResponse) UnmarshalJSON(data []byte) error {
	var response struct{ Members json.RawMessage }
	if err := json.Unmarshal(data, &response); err != nil {
		return err
	}
	if len(response.Members) == 0 || string(response.Members) == jsonNull {
		return fmt.Errorf("%w: missing members", errInvalidMemberResponse)
	}
	var members []struct{ ClientURLs json.RawMessage }
	if err := json.Unmarshal(response.Members, &members); err != nil {
		return fmt.Errorf("%w: decode members: %v", errInvalidMemberResponse, err)
	}
	var hosts []string
	for _, member := range members {
		if len(member.ClientURLs) == 0 || string(member.ClientURLs) == jsonNull {
			continue
		}
		var urls []string
		if err := json.Unmarshal(member.ClientURLs, &urls); err != nil {
			return fmt.Errorf("%w: decode client URLs: %v", errInvalidMemberResponse, err)
		}
		for _, host := range urls {
			if host != "" && !slices.Contains(hosts, host) {
				hosts = append(hosts, host)
			}
		}
	}
	if len(hosts) == 0 {
		return fmt.Errorf("%w: no usable client URL", errInvalidMemberResponse)
	}
	r.hosts = hosts
	return nil
}

func (c *EtcdCluster) updateMembers(ctx context.Context) error {
	cfg := c.configSnapshot()
	var response memberListResponse
	if err := c.call(ctx, apiMemberList, struct{}{}, &response); err != nil {
		if errors.Is(err, errInvalidMemberResponse) {
			c.clearMemberHosts(cfg)
		}
		return err
	}
	hosts := response.hosts
	c.mu.Lock()
	if slices.Equal(cfg.Hosts, c.configSnapshot().Hosts) {
		selected := ""
		if len(c.hosts) > 0 && c.selected < len(c.hosts) {
			selected = c.hosts[c.selected]
		}
		c.hosts = hosts
		c.selected = max(0, slices.Index(hosts, selected))
	}
	c.mu.Unlock()
	return nil
}

func (c *EtcdCluster) startAuthentication(now time.Time) int {
	authorization := c.configSnapshot().Authorization
	name, password, _ := strings.Cut(authorization, ":")
	if name == "" {
		return 0
	}
	c.mu.Lock()
	if c.closing || c.authBusy || c.token != "" && now.Before(c.nextAuth) || len(c.hosts) == 0 {
		c.mu.Unlock()
		return 0
	}
	authenticate := c.token == ""
	c.authBusy = true
	c.jobs.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.jobs.Done()
		var err error
		if authenticate {
			var response struct{ Token string }
			err = c.call(c.ctx, apiAuthenticate, map[string]string{fieldUserName: name, fieldPassword: password}, &response)
			if err == nil && response.Token == "" {
				err = errors.New("empty etcd token")
			}
			if err == nil {
				c.mu.Lock()
				if authorization == c.configSnapshot().Authorization {
					c.token = response.Token
				}
				c.mu.Unlock()
			}
		} else {
			err = c.call(c.ctx, apiUserGet, map[string]string{fieldUserName: name}, &struct{}{})
		}
		c.mu.Lock()
		c.authBusy = false
		if err == nil {
			c.nextAuth = time.Now().Add(authRefreshInterval)
		} else {
			c.nextAuth = time.Now().Add(authRetryInterval)
		}
		c.mu.Unlock()
		if err == nil {
			c.Tick()
		}
	}()
	return 1
}

func (c *EtcdCluster) startLease(now time.Time) int {
	interval := c.GetConfKeepaliveInterval()
	requestTimeout := min(time.Duration(c.GetHTTPTimeoutMs())*time.Millisecond, interval)
	c.mu.Lock()
	if c.closing || !c.enableLease || c.leaseBusy || len(c.hosts) == 0 || c.lease != 0 && now.Before(c.nextLease) ||
		c.configSnapshot().Authorization != "" && c.token == "" {
		c.mu.Unlock()
		return 0
	}
	lease, epoch := c.lease, c.leaseEpoch
	leaseCtx, cancel := context.WithCancel(c.ctx)
	c.cancelLease = cancel
	c.leaseBusy = true
	c.jobs.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.jobs.Done()
		ctx, timeoutCancel := context.WithTimeout(leaseCtx, requestTimeout)
		id, ttl, err := c.requestLease(ctx, lease)
		timeoutCancel()
		cancel()
		c.mu.Lock()
		c.leaseBusy = false
		if epoch != c.leaseEpoch {
			c.mu.Unlock()
			return
		}
		c.cancelLease = nil
		if err != nil || id == 0 || ttl <= 0 {
			c.nextLease = time.Now().Add(c.GetConfKeepaliveRetryInterval())
			var listeners []*clusterListener
			if err == nil && (id == 0 || ttl <= 0) && lease != 0 {
				c.lease = 0
				c.ready = false
				listeners = c.changeRunningLocked(false)
			}
			c.mu.Unlock()
			c.notifyState(listeners)
			return
		}
		changed := lease != id
		c.lease = id
		c.nextLease = time.Now().Add(interval)
		c.mu.Unlock()
		c.activate(changed)
		c.startDeletions()
	}()
	return 1
}

func (c *EtcdCluster) requestLease(ctx context.Context, lease int64) (int64, int64, error) {
	var response struct {
		ID, TTL json.Number
		Result  *struct{ ID, TTL json.Number }
	}
	path := apiLeaseKeepalive
	body := map[string]int64{fieldLeaseID: lease}
	if lease == 0 {
		path = apiLeaseGrant
		timeout := c.GetConfKeepaliveTimeout()
		body[fieldLeaseTTL] = max(minLeaseTTLSeconds, (int64(timeout)+int64(time.Second)-1)/int64(time.Second))
	}
	if err := c.call(ctx, path, body, &response); err != nil {
		return 0, 0, err
	}
	if response.Result != nil {
		response.ID, response.TTL = response.Result.ID, response.Result.TTL
	}
	id, err := signed(response.ID)
	if err != nil {
		return 0, 0, err
	}
	ttl, err := signed(response.TTL)
	return id, ttl, err
}

func (c *EtcdCluster) activate(leaseChanged bool) {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	listeners := c.changeRunningLocked(true)
	watchers := c.pendingWatchers
	c.pendingWatchers = nil
	pending, retry := c.pendingActors, c.retryActors
	c.pendingActors, c.retryActors = nil, nil
	var actors []*EtcdKeepalive
	if leaseChanged {
		// A new lease invalidates every registration, even an unchanged value.
		actors = slices.Clone(c.actors)
		pending, retry = nil, nil
	}
	c.mu.Unlock()
	for _, actor := range actors {
		actor.bumpGeneration()
	}
	for _, actor := range retry {
		actor.bumpGeneration()
		delete(pending, actor)
	}
	c.notifyState(listeners)
	for watcher := range watchers {
		watcher.start(c)
	}
	for _, actor := range actors {
		c.startActor(actor)
	}
	for _, actor := range retry {
		c.startActor(actor)
	}
	for actor := range pending {
		c.startActor(actor)
	}
	c.ResolveReady()
}

func (c *EtcdCluster) startActor(actor *EtcdKeepalive) int {
	c.mu.Lock()
	if c.closing || actor == nil {
		c.mu.Unlock()
		return 0
	}
	lease := c.lease
	c.jobs.Add(1)
	actor.mu.Lock()
	if actor.removed || actor.lease == lease && actor.generation == actor.applied && actor.checked && actor.passed {
		actor.mu.Unlock()
		c.jobs.Done()
		c.mu.Unlock()
		return 0
	}
	if actor.running {
		actor.queued = true
		actor.mu.Unlock()
		c.jobs.Done()
		c.mu.Unlock()
		return 0
	}
	actor.running = true
	actor.mu.Unlock()
	c.mu.Unlock()
	go func() {
		defer c.jobs.Done()
		err := actor.refresh(c.ctx, c, lease)
		actor.mu.Lock()
		actor.running = false
		queued := actor.queued
		actor.queued = false
		actor.mu.Unlock()
		c.mu.Lock()
		if err != nil && c.hasActor(actor) {
			c.ready = false
			if !slices.Contains(c.retryActors, actor) {
				c.retryActors = append(c.retryActors, actor)
			}
		}
		c.mu.Unlock()
		c.ResolveReady()
		if queued {
			c.startActor(actor)
		}
	}()
	return 1
}

func (c *EtcdCluster) startDeletions() int {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return 0
	}
	type deletion struct {
		path  string
		tries int
	}
	var pending []deletion
	for path, tries := range c.deletions {
		if c.deleting[path] {
			continue
		}
		c.deleting[path] = true
		pending = append(pending, deletion{path: path, tries: tries})
		c.jobs.Add(1)
	}
	c.mu.Unlock()
	for _, item := range pending {
		go func() {
			defer c.jobs.Done()
			err := c.Delete(c.ctx, item.path, RangeEndPrefix, false)
			if err != nil && strings.HasSuffix(err.Error(), httpNotFoundSuffix) {
				err = nil
			}
			c.mu.Lock()
			if tries, ok := c.deletions[item.path]; ok && tries == item.tries {
				maximum := c.keepaliveRetryTimes
				if maximum == 0 {
					maximum = defaultRegistrationRetryCount
				}
				if err == nil || uint64(item.tries+1) > maximum {
					delete(c.deletions, item.path)
				} else {
					c.deletions[item.path] = item.tries + 1
				}
			}
			delete(c.deleting, item.path)
			c.mu.Unlock()
		}()
	}
	return len(pending)
}

// Close cancels streams and prevents new callbacks immediately. The returned
// channel closes after optional revoke and state cleanup; an already-running
// user callback is not waited on, so it may safely wait for this channel.
func (c *EtcdCluster) Close(revoke bool) <-chan struct{} {
	c.mu.Lock()
	c.initLocked()
	if c.shutdown {
		closed := c.closed
		c.mu.Unlock()
		return closed
	}
	c.shutdown, c.closing = true, true
	listeners := c.changeRunningLocked(false)
	c.ready = false
	c.cancel()
	actors := slices.Clone(c.actors)
	watchers := slices.Clone(c.watchers)
	clear(c.deletions)
	revokeCtx, cancelRevoke := context.WithCancel(context.Background())
	c.cancelRevoke = cancelRevoke
	closed, workersDone := c.closed, c.workersDone
	lease := c.lease
	c.lease = 0
	c.running = false
	c.actors = nil
	c.retryActors = nil
	c.watchers = nil
	c.pendingActors, c.pendingWatchers = nil, nil
	c.actorPaths = nil
	c.up, c.down = nil, nil
	c.mu.Unlock()
	for _, actor := range actors {
		actor.Close(false)
	}
	for _, watcher := range watchers {
		watcher.Close()
	}
	go func() {
		defer cancelRevoke()
		var closeErr error
		if revoke && lease != 0 {
			closeErr = c.call(revokeCtx, apiLeaseRevoke, map[string]int64{fieldLeaseID: lease}, &struct{}{})
		}
		c.mu.Lock()
		c.closeErr = closeErr
		c.ready = false
		c.mu.Unlock()
		close(closed)
		go func() {
			c.jobs.Wait()
			if c.ownedClient {
				c.client.CloseIdleConnections()
			}
			close(workersDone)
		}()
	}()
	c.notifyState(listeners)
	return closed
}

// Reset restores the cluster defaults synchronously unless a cluster callback
// is active. In that case it requests a reset and returns so the callback can exit.
// External callers that need a completion barrier should use <-c.RequestReset().
func (c *EtcdCluster) Reset() {
	done := c.RequestReset()
	if c.callbacks.Load() == 0 {
		<-done
	}
}

// RequestReset closes the cluster and returns a shared completion signal for
// overlapping requests. Only wait on it outside callbacks of this cluster.
func (c *EtcdCluster) RequestReset() <-chan struct{} {
	c.mu.Lock()
	c.initLocked()
	if done := c.resetDone; done != nil {
		c.mu.Unlock()
		return done
	}
	done := make(chan struct{})
	c.resetDone = done
	workersDone := c.workersDone
	c.mu.Unlock()
	c.Close(false)
	go func() {
		<-workersDone
		c.finishReset()
	}()
	return done
}

func (c *EtcdCluster) finishReset() {
	c.mu.Lock()
	c.config.Store(defaultEtcdConfig())
	c.hosts = nil
	c.selected = 0
	c.token = ""
	c.lease = 0
	c.running, c.ready, c.closing, c.shutdown = false, false, false, false
	c.memberBusy, c.authBusy, c.leaseBusy = false, false, false
	c.nextMembers, c.nextAuth, c.nextLease = time.Time{}, time.Time{}, time.Time{}
	c.enableLease = false
	c.cancelLease = nil
	c.leaseEpoch++
	c.deletions = make(map[string]int)
	c.deleting = make(map[string]bool)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.closed = make(chan struct{})
	c.workersDone = make(chan struct{})
	c.closeErr = nil
	c.cancelRevoke = nil
	c.stats = EtcdClusterStats{}
	c.keepaliveRetryTimes = defaultRegistrationRetryCount
	c.previousTimeout = false
	if c.ownedClient {
		c.client, _ = newHTTPClient(defaultEtcdConfig())
	}
	close(c.resetDone)
	c.resetDone = nil
	c.mu.Unlock()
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
	config = normalizeEtcdConfig(config)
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
	c.initLocked()
	if c.closing {
		c.mu.Unlock()
		return errors.New("etcd cluster is closing")
	}
	oldConfig := c.configSnapshot()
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
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed == nil {
		return nil
	}
	select {
	case <-closed:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.closeErr
	default:
		return nil
	}
}
