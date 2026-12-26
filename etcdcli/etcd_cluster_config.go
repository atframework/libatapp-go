package etcdcli

import (
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Direct construction and Reset follow the C++ client defaults. The app
// configuration loader can supply different values from the proto options.
const (
	defaultMemberUpdateInterval      = 5 * time.Minute
	defaultMemberRetryInterval       = time.Minute
	defaultLeaseTimeout              = 16 * time.Second
	defaultLeaseRefreshInterval      = 5 * time.Second
	defaultRegistrationRetryInterval = 3 * time.Second
	defaultRegistrationRetryCount    = 8
)

const (
	defaultRequestTimeout     = 10 * time.Second
	defaultInitRequestTimeout = 3 * time.Second
	defaultConnectTimeout     = 5 * time.Second
)

func (c *EtcdCluster) changeConfig(update func(*pb.AtappEtcd)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	cfg := c.configSnapshot().Clone()
	update(cfg)
	c.config.Store(cfg)
}
func (c *EtcdCluster) GetConfHosts() []string { return slices.Clone(c.configSnapshot().Hosts) }
func (c *EtcdCluster) SetConfHosts(hosts []string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) {
		cfg.Hosts = slices.Clone(hosts)
		c.hosts = slices.Clone(hosts)
		if len(c.hosts) > 1 {
			c.selected = rand.IntN(len(c.hosts))
		} else {
			c.selected = 0
		}
	})
}
func (c *EtcdCluster) GetConfAuthorization() string { return c.configSnapshot().Authorization }
func (c *EtcdCluster) SetConfAuthorization(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) {
		if v != cfg.Authorization {
			c.token = ""
		}
		cfg.Authorization = v
	})
}
func (c *EtcdCluster) PickConfAuthorization() (string, string) {
	username, password, _ := strings.Cut(c.GetConfAuthorization(), ":")
	return username, password
}
func (c *EtcdCluster) GetConfEtcdMembersAutoUpdateHosts() bool {
	return c.configSnapshot().GetCluster().GetAutoUpdate()
}
func (c *EtcdCluster) SetConfEtcdMembersAutoUpdateHosts(v bool) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().AutoUpdate = v })
}
func (c *EtcdCluster) GetConfKeepaliveRetryTimes() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	return c.keepaliveRetryTimes
}
func (c *EtcdCluster) SetConfKeepaliveRetryTimes(v uint64) {
	c.mu.Lock()
	c.initLocked()
	c.keepaliveRetryTimes = v
	c.mu.Unlock()
}
func (c *EtcdCluster) ResolveReady() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.running || c.closing || c.ready {
		return
	}
	for _, actor := range c.actors {
		actor.mu.Lock()
		ready := actor.checked && actor.passed && actor.hasData && actor.generation == actor.applied && actor.lease == c.lease
		actor.mu.Unlock()
		if !ready {
			return
		}
	}
	c.ready = true
}
func (c *EtcdCluster) GetConfEtcdMembersUpdateInterval() time.Duration {
	return duration(c.configSnapshot().GetCluster().GetUpdateInterval().AsDuration(), defaultMemberUpdateInterval)
}
func (c *EtcdCluster) SetConfEtcdMembersUpdateInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().UpdateInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfEtcdMembersUpdateIntervalMin(v int64) {
	c.SetConfEtcdMembersUpdateInterval(time.Duration(v) * time.Minute)
}
func (c *EtcdCluster) GetConfEtcdMembersRetryInterval() time.Duration {
	return duration(c.configSnapshot().GetCluster().GetRetryInterval().AsDuration(), defaultMemberRetryInterval)
}
func (c *EtcdCluster) SetConfEtcdMembersRetryInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().RetryInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfEtcdMembersRetryIntervalMin(v int64) {
	c.SetConfEtcdMembersRetryInterval(time.Duration(v) * time.Minute)
}
func (c *EtcdCluster) GetConfKeepaliveTimeout() time.Duration {
	return duration(c.configSnapshot().GetKeepalive().GetTimeout().AsDuration(), defaultLeaseTimeout)
}
func (c *EtcdCluster) SetConfKeepaliveTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().Timeout = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveTimeoutSec(v int64) {
	c.SetConfKeepaliveTimeout(time.Duration(v) * time.Second)
}
func (c *EtcdCluster) GetConfKeepaliveInterval() time.Duration {
	return duration(c.configSnapshot().GetKeepalive().GetTtl().AsDuration(), defaultLeaseRefreshInterval)
}
func (c *EtcdCluster) SetConfKeepaliveInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().Ttl = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveIntervalSec(v int64) {
	c.SetConfKeepaliveInterval(time.Duration(v) * time.Second)
}
func (c *EtcdCluster) GetConfKeepaliveRetryInterval() time.Duration {
	return duration(c.configSnapshot().GetKeepalive().GetRetryInterval().AsDuration(), defaultRegistrationRetryInterval)
}
func (c *EtcdCluster) SetConfKeepaliveRetryInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().RetryInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveRetryIntervalSec(v int64) {
	c.SetConfKeepaliveRetryInterval(time.Duration(v) * time.Second)
}

func (c *EtcdCluster) GetConfHTTPTimeout() time.Duration {
	req := c.configSnapshot().GetRequest()
	if c.IsReady() {
		return duration(req.GetTimeout().AsDuration(), defaultRequestTimeout)
	}
	return duration(req.GetInitializationTimeout().AsDuration(), defaultInitRequestTimeout)
}
func (c *EtcdCluster) SetConfHTTPRequestTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableRequest().Timeout = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfHTTPInitializationTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableRequest().InitializationTimeout = durationpb.New(v) })
}
func (c *EtcdCluster) GetConfHTTPConnectTimeout() time.Duration {
	return duration(c.configSnapshot().GetRequest().GetConnectTimeout().AsDuration(), defaultConnectTimeout)
}
func (c *EtcdCluster) SetConfHTTPConnectTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableRequest().ConnectTimeout = durationpb.New(v) })
}
func (c *EtcdCluster) GetConfDNSCacheTimeout() time.Duration {
	return c.configSnapshot().GetRequest().GetDnsCacheTimeout().AsDuration()
}
func (c *EtcdCluster) SetConfDNSCacheTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableRequest().DnsCacheTimeout = durationpb.New(v) })
}
func (c *EtcdCluster) GetConfDNSServers() string {
	return c.configSnapshot().GetRequest().GetDnsServers()
}
func (c *EtcdCluster) SetConfDNSServers(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableRequest().DnsServers = v })
}
func (c *EtcdCluster) GetConfHTTPDebugMode() bool { return c.configSnapshot().GetHttp().GetDebug() }
func (c *EtcdCluster) SetConfHTTPDebugMode(v bool) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().Debug = v })
}
func (c *EtcdCluster) GetConfUserAgent() string { return c.configSnapshot().GetHttp().GetUserAgent() }
func (c *EtcdCluster) SetConfUserAgent(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().UserAgent = v })
}
func (c *EtcdCluster) GetConfProxy() string { return c.configSnapshot().GetHttp().GetProxy() }
func (c *EtcdCluster) SetConfProxy(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().Proxy = v })
}
func (c *EtcdCluster) GetConfNoProxy() string { return c.configSnapshot().GetHttp().GetNoProxy() }
func (c *EtcdCluster) SetConfNoProxy(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().NoProxy = v })
}
func (c *EtcdCluster) GetConfProxyUserName() string {
	return c.configSnapshot().GetHttp().GetProxyUserName()
}
func (c *EtcdCluster) SetConfProxyUserName(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().ProxyUserName = v })
}
func (c *EtcdCluster) GetConfProxyPassword() string {
	return c.configSnapshot().GetHttp().GetProxyPassword()
}
func (c *EtcdCluster) SetConfProxyPassword(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableHttp().ProxyPassword = v })
}
func (c *EtcdCluster) GetConfSSLEnableALPN() bool { return c.configSnapshot().GetSsl().GetEnableAlpn() }
func (c *EtcdCluster) SetConfSSLEnableALPN(v bool) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().EnableAlpn = v })
}
func (c *EtcdCluster) GetConfSSLVerifyPeer() bool { return c.configSnapshot().GetSsl().GetVerifyPeer() }
func (c *EtcdCluster) SetConfSSLVerifyPeer(v bool) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().VerifyPeer = v })
}
func (c *EtcdCluster) GetConfSSLMinVersion() string {
	return c.configSnapshot().GetSsl().GetSslMinVersion()
}
func (c *EtcdCluster) SetConfSSLMinVersion(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslMinVersion = v })
}
func (c *EtcdCluster) GetConfSSLCipherList() string {
	return c.configSnapshot().GetSsl().GetSslCipherList()
}
func (c *EtcdCluster) SetConfSSLCipherList(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslCipherList = v })
}
func (c *EtcdCluster) GetConfSSLCipherListTLS13() string {
	return c.configSnapshot().GetSsl().GetSslCipherListTls13()
}
func (c *EtcdCluster) SetConfSSLCipherListTLS13(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslCipherListTls13 = v })
}
func (c *EtcdCluster) GetConfSSLCACert() string { return c.configSnapshot().GetSsl().GetSslCaCert() }
func (c *EtcdCluster) SetConfSSLCACert(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslCaCert = v })
}
func (c *EtcdCluster) GetConfSSLClientCert() string {
	return c.configSnapshot().GetSsl().GetSslClientCert()
}
func (c *EtcdCluster) SetConfSSLClientCert(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslClientCert = v })
}
func (c *EtcdCluster) GetConfSSLClientCertType() string {
	return c.configSnapshot().GetSsl().GetSslClientCertType()
}
func (c *EtcdCluster) SetConfSSLClientCertType(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslClientCertType = v })
}
func (c *EtcdCluster) GetConfSSLClientKey() string {
	return c.configSnapshot().GetSsl().GetSslClientKey()
}
func (c *EtcdCluster) SetConfSSLClientKey(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslClientKey = v })
}
func (c *EtcdCluster) GetConfSSLClientKeyType() string {
	return c.configSnapshot().GetSsl().GetSslClientKeyType()
}
func (c *EtcdCluster) SetConfSSLClientKeyType(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslClientKeyType = v })
}
func (c *EtcdCluster) GetConfSSLClientKeyPasswd() string {
	return c.configSnapshot().GetSsl().GetSslClientKeyPasswd()
}
func (c *EtcdCluster) SetConfSSLClientKeyPasswd(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslClientKeyPasswd = v })
}
func (c *EtcdCluster) GetConfSSLProxyCACert() string {
	return c.configSnapshot().GetSsl().GetSslProxyCaCert()
}
func (c *EtcdCluster) SetConfSSLProxyCACert(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyCaCert = v })
}
func (c *EtcdCluster) GetConfSSLProxyCert() string {
	return c.configSnapshot().GetSsl().GetSslProxyCert()
}
func (c *EtcdCluster) SetConfSSLProxyCert(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyCert = v })
}
func (c *EtcdCluster) GetConfSSLProxyCertType() string {
	return c.configSnapshot().GetSsl().GetSslProxyCertType()
}
func (c *EtcdCluster) SetConfSSLProxyCertType(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyCertType = v })
}
func (c *EtcdCluster) GetConfSSLProxyKey() string {
	return c.configSnapshot().GetSsl().GetSslProxyKey()
}
func (c *EtcdCluster) SetConfSSLProxyKey(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyKey = v })
}
func (c *EtcdCluster) GetConfSSLProxyKeyType() string {
	return c.configSnapshot().GetSsl().GetSslProxyKeyType()
}
func (c *EtcdCluster) SetConfSSLProxyKeyType(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyKeyType = v })
}
func (c *EtcdCluster) GetConfSSLProxyKeyPasswd() string {
	return c.configSnapshot().GetSsl().GetSslProxyKeyPasswd()
}
func (c *EtcdCluster) SetConfSSLProxyKeyPasswd(v string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableSsl().SslProxyKeyPasswd = v })
}

type ClusterFlag uint32

const (
	ClusterClosing                ClusterFlag = 0x0001
	ClusterRunning                ClusterFlag = 0x0002
	ClusterReady                  ClusterFlag = 0x0004
	ClusterEnableLease            ClusterFlag = 0x0100
	ClusterPreviousRequestTimeout ClusterFlag = 0x0200
)

func (c *EtcdCluster) CheckFlag(f ClusterFlag) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return (f&ClusterClosing != 0 && c.closing) || (f&ClusterRunning != 0 && c.running) ||
		(f&ClusterReady != 0 && c.ready) || (f&ClusterEnableLease != 0 && c.enableLease) ||
		(f&ClusterPreviousRequestTimeout != 0 && c.previousTimeout)
}

func (c *EtcdCluster) SetFlag(f ClusterFlag, value bool) {
	c.mu.Lock()
	c.initLocked()
	if c.shutdown {
		c.mu.Unlock()
		return
	}
	var listeners []*clusterListener
	grant := false
	switch f {
	case ClusterClosing:
		c.closing = value
	case ClusterRunning:
		listeners = c.changeRunningLocked(value)
	case ClusterReady:
		c.ready = value
	case ClusterEnableLease:
		if c.enableLease != value {
			c.enableLease = value
			c.leaseEpoch++
			grant = value
			if !value && c.cancelLease != nil {
				c.cancelLease()
			}
		}
	case ClusterPreviousRequestTimeout:
		c.previousTimeout = value
	}
	c.mu.Unlock()
	c.notifyState(listeners)
	if grant {
		c.Tick()
	}
}
