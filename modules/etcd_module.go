package modules

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

const (
	fallbackEtcdInitTimeout      = 10 * time.Second
	minEtcdInitTickInterval      = 16 * time.Millisecond
	registrationCheckLimit       = 5
	maxRegistrationRequestErrors = 5
)

// EtcdModule owns one registry and the actors registered under its configured prefix.
type EtcdModule struct {
	mu      sync.RWMutex
	cluster *etcdcli.EtcdCluster
	config  *pb.AtappEtcd
	path    string
}

const etcdRootPath = "/"

func GenerateEtcdPath(path string) string {
	if path == "" {
		return etcdRootPath
	}
	if strings.HasSuffix(path, "/") || strings.HasSuffix(path, "\\") {
		return path
	}
	return path + "/"
}
func (m *EtcdModule) GetEtcdCluster() *etcdcli.EtcdCluster {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cluster == nil {
		// An unconfigured cluster owns no active HTTP requests or workers.
		m.cluster, _ = etcdcli.NewEtcdCluster(nil, nil)
	}
	return m.cluster
}
func (m *EtcdModule) IsEtcdEnabled() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.config.GetEnable() && len(m.config.GetHosts()) > 0
}
func (m *EtcdModule) GetConfigurePath() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.path == "" {
		m.path = GenerateEtcdPath(m.config.GetPath())
	}
	return m.path
}
func (m *EtcdModule) GetConfigure() *pb.AtappEtcd {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.config.Clone()
}
func (m *EtcdModule) Reload(cfg *pb.AtappEtcd) error {
	var err error
	m.mu.Lock()
	defer m.mu.Unlock()
	if cfg.GetEnable() && len(cfg.GetHosts()) > 0 {
		if m.cluster != nil {
			err = m.cluster.Reload(cfg)
		} else {
			m.cluster, err = etcdcli.NewEtcdCluster(cfg, nil)
		}
	} else if m.config.GetEnable() && len(m.config.GetHosts()) > 0 {
		// An active cluster keeps its configuration until the app restarts.
		return nil
	}
	if err == nil {
		m.config = cfg.Clone()
	}
	return err
}
func (m *EtcdModule) AddKeepaliveActor(value, path string) *etcdcli.EtcdKeepalive {
	cluster := m.GetEtcdCluster()
	if cluster == nil {
		return nil
	}
	a := etcdcli.NewEtcdKeepalive(cluster, path)
	a.SetValue(value)
	a.SetCheckerValue(value)
	if !cluster.AddKeepalive(a) {
		return nil
	}
	return a
}
func (m *EtcdModule) AddWatcher(path, end string, fn func(etcdcli.WatchResponse)) *etcdcli.EtcdWatcher {
	cluster := m.GetEtcdCluster()
	if cluster == nil {
		return nil
	}
	w := etcdcli.NewEtcdWatcher(cluster, path, end)
	w.SetConfFromProtobuf(m.GetConfigure().GetWatcher())
	w.SetEventHandler(fn)
	if !cluster.AddWatcher(w) {
		return nil
	}
	return w
}

func (m *EtcdModule) Init(cfg *pb.AtappEtcd) error { return m.Reload(cfg) }
func (m *EtcdModule) IsClusterInit() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cluster != nil && m.config.GetEnable() && len(m.config.GetHosts()) > 0
}
func (m *EtcdModule) IsClusterClosing() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cluster != nil && m.cluster.IsClosing()
}
func (m *EtcdModule) Tick() int {
	if !m.IsEtcdEnabled() {
		return 0
	}
	return m.GetEtcdCluster().Tick()
}
func (m *EtcdModule) Stop(revokeLease bool) (bool, error) {
	m.mu.RLock()
	c := m.cluster
	m.mu.RUnlock()
	if c == nil {
		return true, nil
	}
	select {
	case <-c.Close(revokeLease):
		m.mu.Lock()
		if c == m.cluster {
			m.cluster = nil
			m.config = nil
			m.path = ""
		}
		m.mu.Unlock()
		return true, c.GetCloseError()
	default:
		return false, nil
	}
}
func (m *EtcdModule) Reset() {
	m.mu.Lock()
	c := m.cluster
	m.cluster = nil
	m.config = nil
	m.path = ""
	m.mu.Unlock()
	if c != nil {
		<-c.Close(false)
	}
}

func (m *EtcdModule) CheckKeepaliveActorStartSuccess(ctx context.Context, actors ...*etcdcli.EtcdKeepalive) bool {
	return m.waitForKeepalives(ctx, actors, nil, nil, nil) == nil
}
func (m *EtcdModule) waitForKeepalives(parent context.Context, actors []*etcdcli.EtcdKeepalive, stop <-chan struct{}, frames <-chan watchFrame, apply func(watchFrame)) error {
	if !m.IsEtcdEnabled() {
		return fmt.Errorf("etcd discovery is disabled")
	}
	for _, a := range actors {
		if a == nil {
			return fmt.Errorf("etcd keepalive actor is nil")
		}
	}
	config := m.GetConfigure()
	cluster := m.GetEtcdCluster()
	timeout := config.GetInit().GetTimeout().AsDuration()
	if timeout <= 0 {
		timeout = fallbackEtcdInitTimeout
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	timer := time.NewTicker(max(minEtcdInitTickInterval, config.GetInit().GetTickInterval().AsDuration()))
	defer timer.Stop()
	for {
		cluster.Tick()
		ready := true
		for _, a := range actors {
			if a == nil {
				continue
			}
			checked, pass, _, tries := a.CheckStatus()
			if checked && !pass || !checked && (tries >= registrationCheckLimit || cluster.GetStats().ContinueErrorRequests > maxRegistrationRequestErrors) {
				return fmt.Errorf("etcd registration check failed for %s", a.GetPath())
			}
			ready = ready && checked && pass
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return context.Canceled
		case frame := <-frames:
			apply(frame)
		case <-timer.C:
		}
	}
}
