package etcdcli

import (
	"slices"
	"strings"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (c *EtcdCluster) changeConfig(update func(*pb.AtappEtcd)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg := c.config.Load().Clone()
	update(cfg)
	c.config.Store(cfg)
}
func (c *EtcdCluster) GetConfHosts() []string { return slices.Clone(c.config.Load().Hosts) }
func (c *EtcdCluster) SetConfHosts(hosts []string) {
	c.changeConfig(func(cfg *pb.AtappEtcd) {
		cfg.Hosts = slices.Clone(hosts)
		c.hosts = slices.Clone(hosts)
		c.selected = 0
	})
}
func (c *EtcdCluster) GetConfAuthorization() string { return c.config.Load().Authorization }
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
	return c.config.Load().GetCluster().GetAutoUpdate()
}
func (c *EtcdCluster) SetConfEtcdMembersAutoUpdateHosts(v bool) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().AutoUpdate = v })
}
func (c *EtcdCluster) GetConfKeepaliveRetryTimes() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.keepaliveRetryTimes
}
func (c *EtcdCluster) SetConfKeepaliveRetryTimes(v uint64) {
	c.mu.Lock()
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
		checked, passed, _, _ := actor.CheckStatus()
		if !checked || !passed {
			return
		}
	}
	c.ready = true
}
func (c *EtcdCluster) GetConfEtcdMembersUpdateInterval() time.Duration {
	return duration(c.config.Load().GetCluster().GetUpdateInterval().AsDuration(), 5*time.Minute)
}
func (c *EtcdCluster) SetConfEtcdMembersUpdateInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().UpdateInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfEtcdMembersUpdateIntervalMin(v int64) {
	c.SetConfEtcdMembersUpdateInterval(time.Duration(v) * time.Minute)
}
func (c *EtcdCluster) GetConfEtcdMembersRetryInterval() time.Duration {
	return duration(c.config.Load().GetCluster().GetRetryInterval().AsDuration(), time.Minute)
}
func (c *EtcdCluster) SetConfEtcdMembersRetryInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableCluster().RetryInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfEtcdMembersRetryIntervalMin(v int64) {
	c.SetConfEtcdMembersRetryInterval(time.Duration(v) * time.Minute)
}
func (c *EtcdCluster) GetConfKeepaliveTimeout() time.Duration {
	return duration(c.config.Load().GetKeepalive().GetTimeout().AsDuration(), 16*time.Second)
}
func (c *EtcdCluster) SetConfKeepaliveTimeout(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().Timeout = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveTimeoutSec(v int64) {
	c.SetConfKeepaliveTimeout(time.Duration(v) * time.Second)
}
func (c *EtcdCluster) GetConfKeepaliveInterval() time.Duration {
	return duration(c.config.Load().GetKeepalive().GetTtl().AsDuration(), 5*time.Second)
}
func (c *EtcdCluster) SetConfKeepaliveInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().Ttl = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveIntervalSec(v int64) {
	c.SetConfKeepaliveInterval(time.Duration(v) * time.Second)
}
func (c *EtcdCluster) GetConfKeepaliveRetryInterval() time.Duration {
	return duration(c.config.Load().GetKeepalive().GetRetryInterval().AsDuration(), 3*time.Second)
}
func (c *EtcdCluster) SetConfKeepaliveRetryInterval(v time.Duration) {
	c.changeConfig(func(cfg *pb.AtappEtcd) { cfg.MutableKeepalive().RetryInterval = durationpb.New(v) })
}
func (c *EtcdCluster) SetConfKeepaliveRetryIntervalSec(v int64) {
	c.SetConfKeepaliveRetryInterval(time.Duration(v) * time.Second)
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
