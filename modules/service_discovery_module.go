package modules

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/atframework/atframe-utils-go/log"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	serviceDiscoveryModuleName   = "service_discovery"
	primaryClusterID             = 1
	firstExternalClusterIndex    = 1
	defaultDiscoveryTickInterval = 128 * time.Millisecond
	minDiscoveryTickInterval     = 32 * time.Millisecond
	discoveryInboxCapacity       = 128
)

const (
	discoveryDirTopology = "topology"
	discoveryDirByID     = "by_id"
	discoveryDirByName   = "by_name"
	customDiscoveryWatch = "discovery"
)

// Registration and watch slots share the same directory and payload order.
type discoverySlot uint8

const (
	discoverySlotTopology discoverySlot = iota
	discoverySlotByID
	discoverySlotByName
	discoverySlotCount
)

func (slot discoverySlot) directory() string {
	return [discoverySlotCount]string{
		discoverySlotTopology: discoveryDirTopology,
		discoverySlotByID:     discoveryDirByID,
		discoverySlotByName:   discoveryDirByName,
	}[slot]
}

// ID and name streams reconcile against the same discovery snapshot.
type snapshotSlot uint8

const (
	snapshotSlotDiscovery snapshotSlot = iota
	snapshotSlotTopology
	snapshotSlotCount
)

type DiscoveryOwner interface {
	types.AppImpl
	PackDiscovery() pb.Readonly_AtappDiscovery
	PackTopology() pb.Readonly_AtappTopologyInfo
}
type ClusterContext struct {
	closeLogger    func()
	byID, byName   callbacks[DiscoveryWatchEvent]
	topologyEvents callbacks[TopologyWatchEvent]
	EtcdModule
	id                              uint64
	actors                          [discoverySlotCount]*etcdcli.EtcdKeepalive
	watchSerial                     atomic.Uint64
	snapshots                       [snapshotSlotCount]map[uint64]struct{}
	releaseWatch                    [discoverySlotCount]func()
	watchers                        [discoverySlotCount]*etcdcli.EtcdWatcher
	started                         bool
	discoveryHeader, topologyHeader etcdcli.EtcdResponseHeader
}
type watchFrame struct {
	streamID uint64
	custom   bool
	done     <-chan struct{}
	source   *ClusterContext
	dir      string
	data     etcdcli.WatchResponse
}

const (
	refreshTopology uint32 = 1 << iota
	refreshDiscovery
	refreshArea
	refreshMetadata
)

type ServiceDiscoveryModule struct {
	events        discoveryEvents
	disabled      atomic.Bool
	refresh       atomic.Uint32
	ticking       atomic.Bool
	lastTopology  atomic.Pointer[pb.Readonly_AtappTopologyInfo]
	lastDiscovery atomic.Pointer[pb.Readonly_AtappDiscovery]
	types.AppModuleBase
	owner        DiscoveryOwner
	mu           sync.RWMutex
	primary      *ClusterContext
	contexts     []*ClusterContext
	nodes        etcdcli.EtcdDiscoverySet
	topology     map[uint64]TopologyStorage
	inbox        chan watchFrame
	ctx          context.Context
	cancel       context.CancelFunc
	stopped      []<-chan struct{}
	nextTick     time.Time
	tickInterval time.Duration
	onDiscovery  func(etcdcli.EtcdWatchEvent, *etcdcli.EtcdDiscoveryNode)
	onTopology   func(etcdcli.EtcdWatchEvent, *pb.AtappTopologyInfo)
}

func NewServiceDiscoveryModule(owner DiscoveryOwner) *ServiceDiscoveryModule {
	ctx, cancel := context.WithCancel(context.Background())
	return &ServiceDiscoveryModule{
		AppModuleBase: types.CreateAppModuleBase(owner),
		owner:         owner,
		primary:       &ClusterContext{id: primaryClusterID},
		tickInterval:  defaultDiscoveryTickInterval,
		topology:      make(map[uint64]TopologyStorage),
		inbox:         make(chan watchFrame, discoveryInboxCapacity),
		ctx:           ctx,
		cancel:        cancel,
	}
}

func (m *ServiceDiscoveryModule) Name() string { return serviceDiscoveryModuleName }

func (m *ServiceDiscoveryModule) GetGlobalDiscoverySet() *etcdcli.EtcdDiscoverySet { return &m.nodes }

func (m *ServiceDiscoveryModule) GetClusterContext() *ClusterContext {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.primary
}

func (m *ServiceDiscoveryModule) GetExternalClusterContexts() []*ClusterContext {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.contexts) <= firstExternalClusterIndex {
		return nil
	}
	return slices.Clone(m.contexts[firstExternalClusterIndex:])
}

func (m *ServiceDiscoveryModule) SetOnDiscoveryEvent(fn func(etcdcli.EtcdWatchEvent, *etcdcli.EtcdDiscoveryNode)) {
	m.mu.Lock()
	m.onDiscovery = fn
	m.mu.Unlock()
}

func (m *ServiceDiscoveryModule) SetOnTopologyEvent(fn func(etcdcli.EtcdWatchEvent, *pb.AtappTopologyInfo)) {
	m.mu.Lock()
	m.onTopology = fn
	m.mu.Unlock()
}

func (m *ServiceDiscoveryModule) GetTopology(id uint64) pb.Readonly_AtappTopologyInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.topology[id].Info.AsReadonly()
}

const (
	recordFieldID                 = "id"
	recordFieldUpstreamID         = "upstream_id"
	recordFieldTypeID             = "type_id"
	recordFieldProtocolVersion    = "atbus_protocol_version"
	recordFieldMinProtocolVersion = "atbus_protocol_min_version"
	jsonExactIntegerLimit         = 1 << 53
)

func encodeRecord(msg interface {
	MarshalProtoJSON(protojson.MarshalOptions) ([]byte, error)
}) (string, error) {
	// C++ uses proto field names and JSON numbers for integers within the exact JavaScript range.
	raw, err := msg.MarshalProtoJSON(protojson.MarshalOptions{UseProtoNames: true, UseEnumNumbers: true})
	if err != nil {
		return "", err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(raw, &fields); err != nil {
		return "", err
	}
	for _, key := range []string{recordFieldID, recordFieldUpstreamID, recordFieldTypeID, recordFieldProtocolVersion, recordFieldMinProtocolVersion} {
		var s string
		if json.Unmarshal(fields[key], &s) == nil {
			if n, e := strconv.ParseUint(s, 10, 64); e == nil && n < jsonExactIntegerLimit {
				fields[key] = json.RawMessage(s)
			}
		}
	}
	raw, err = json.Marshal(fields)
	return string(raw), err
}

const (
	etcdLevelDisabled slog.Level = 127
	etcdLevelTrace               = slog.LevelDebug - 4
	etcdLevelNotice              = slog.LevelInfo - 2
	etcdLevelFatal               = slog.LevelError + 4
)

func etcdLogLevel(name string) slog.Level {
	switch strings.ToLower(name) {
	case types.LogLevelDisable, types.LogLevelDisabled:
		return etcdLevelDisabled
	case types.LogLevelTrace:
		return etcdLevelTrace
	case types.LogLevelNotice:
		return etcdLevelNotice
	case types.LogLevelFatal:
		return etcdLevelFatal
	case "", types.LogLevelDebug:
		return slog.LevelDebug
	default:
		return log.ConvertLogLevel(name)
	}
}

func (m *ServiceDiscoveryModule) loadLogger(c *ClusterContext) error {
	owner, ok := m.owner.(interface {
		OpenEtcdLogger() (*log.Logger, string, func(), error)
	})
	if !ok {
		return nil
	}
	logger, level, closeLogger, err := owner.OpenEtcdLogger()
	if err != nil {
		return err
	}
	c.GetEtcdCluster().SetLogger(logger, etcdLogLevel(c.GetConfigure().GetLog().GetStartupLevel()), etcdLogLevel(level))
	if c.closeLogger != nil {
		c.closeLogger()
	}
	c.closeLogger = closeLogger
	return nil
}

func (m *ServiceDiscoveryModule) Init(parent context.Context) (err error) {
	conf := m.owner.GetConfig().ConfigPb
	defer func() {
		if err != nil {
			m.Cleanup()
		}
	}()
	for i, cfg := range append([]*pb.AtappEtcd{conf.GetEtcd()}, conf.GetExternalDiscovery()...) {
		if i >= firstExternalClusterIndex && (!cfg.GetEnable() || len(cfg.GetHosts()) == 0) {
			continue
		}
		c := m.primary
		if i >= firstExternalClusterIndex {
			c = &ClusterContext{id: uint64(i + primaryClusterID)}
		}
		if err = c.Init(cfg); err != nil {
			return err
		}
		m.mu.Lock()
		m.contexts = append(m.contexts, c)
		m.mu.Unlock()
		if err = m.loadLogger(c); err != nil {
			return err
		}
	}
	if !m.primary.IsEtcdEnabled() {
		return nil
	}
	for _, c := range m.contexts {
		if err = m.startContext(parent, c, true); err != nil {
			return err
		}
	}
	return nil
}

func (m *ServiceDiscoveryModule) startContext(parent context.Context, c *ClusterContext, wait bool) error {
	cfg := c.GetConfigure()
	keepalive := cfg.GetKeepalive().GetEnabled()
	if keepalive {
		values, err := m.packValues(refreshTopology|refreshDiscovery, true)
		if err != nil {
			return err
		}
		for slot := range discoverySlotCount {
			if _, err := m.initSlotKeepalive(c, slot, values[slot]); err != nil {
				m.resetActors(c)
				return err
			}
		}
	}
	if cfg.GetWatcher().GetEnabled() {
		for slot := range discoverySlotCount {
			if err := m.initSlotWatcher(c, slot); err != nil {
				m.resetActors(c)
				return err
			}
		}
	}
	if wait && keepalive {
		actors := c.internalActors()
		if err := c.waitForKeepalives(parent, actors[:], m.ctx.Done(), m.inbox, m.apply); err != nil {
			m.resetActors(c)
			return err
		}
	}
	c.started = true
	return nil
}

// InitServiceDiscoveryKeepalivesWatchers initializes internal actors and watchers for one registry context.
func (m *ServiceDiscoveryModule) InitServiceDiscoveryKeepalivesWatchers(parent context.Context, c *ClusterContext, checkKeepaliveActorStartSuccess bool) error {
	return m.startContext(parent, c, checkKeepaliveActorStartSuccess)
}

func (m *ServiceDiscoveryModule) Reload() error {
	// Setup calls Reload before Init.
	m.tickInterval = m.owner.GetConfig().ConfigPb.GetEtcd().GetInit().GetTickInterval().AsDuration()
	if m.tickInterval < minDiscoveryTickInterval {
		m.tickInterval = defaultDiscoveryTickInterval
	}
	c := m.GetClusterContext()
	if c == nil || len(m.contexts) == 0 {
		return nil
	}
	cfg := m.owner.GetConfig().ConfigPb.GetEtcd()
	if c.IsEtcdEnabled() && (!cfg.GetEnable() || len(cfg.GetHosts()) == 0) {
		return m.updateValues(refreshTopology | refreshDiscovery)
	}
	if err := c.Reload(cfg); err != nil {
		return err
	}
	if err := m.loadLogger(c); err != nil {
		return err
	}
	return m.updateValues(refreshTopology | refreshDiscovery)
}

func sameTopology(a, b pb.Readonly_AtappTopologyInfo) bool {
	if a == b {
		return true
	}
	if a.GetId() != b.GetId() || a.GetName() != b.GetName() || a.GetUpstreamId() != b.GetUpstreamId() || a.GetVersion() != b.GetVersion() {
		return false
	}
	x, y := a.GetData().GetLabel(), b.GetData().GetLabel()
	if x.Len() != y.Len() {
		return false
	}
	for k, v := range x.All() {
		if other, ok := y.Get(k); !ok || v != other {
			return false
		}
	}
	return true
}

func (m *ServiceDiscoveryModule) packValues(refresh uint32, initial bool) (values [discoverySlotCount]string, err error) {
	var topology pb.Readonly_AtappTopologyInfo
	if refresh&refreshTopology != 0 {
		topology = m.owner.PackTopology()
		if last := m.lastTopology.Load(); initial || last == nil || !sameTopology(*last, topology) {
			values[discoverySlotTopology], err = encodeRecord(topology)
			if err != nil {
				return values, err
			}
		}
	}
	if refresh&(refreshDiscovery|refreshArea|refreshMetadata) != 0 {
		discovery := m.owner.PackDiscovery()
		last := m.lastDiscovery.Load()
		if refresh&refreshDiscovery != 0 || last == nil ||
			refresh&refreshArea != 0 && !discovery.GetArea().Equal(last.GetArea()) ||
			refresh&refreshMetadata != 0 && !discovery.GetMetadata().Equal(last.GetMetadata()) {
			values[discoverySlotByID], err = encodeRecord(discovery)
			if err != nil {
				return values, err
			}
			values[discoverySlotByName] = values[discoverySlotByID]
			m.lastDiscovery.Store(new(discovery))
		}
	}
	if values[discoverySlotTopology] != "" {
		m.lastTopology.Store(new(topology))
	}
	return values, nil
}

func (m *ServiceDiscoveryModule) updateValues(refresh uint32) error {
	values, err := m.packValues(refresh, false)
	if err != nil {
		return err
	}
	for _, c := range m.contexts {
		for i, a := range c.internalActors() {
			if a != nil && values[i] != "" {
				a.SetValue(values[i])
			}
		}
	}
	return nil
}

func (m *ServiceDiscoveryModule) Tick(ctx context.Context) bool {
	if ctx.Err() != nil || !m.ticking.CompareAndSwap(false, true) {
		return false
	}
	defer m.ticking.Store(false)
	now := time.Now()
	if !now.Before(m.nextTick) {
		m.nextTick = now.Add(m.tickInterval)
		if refresh := m.refresh.Swap(0); refresh != 0 {
			_ = m.updateValues(refresh)
		}
		for _, c := range m.contexts {
			if c.IsEtcdEnabled() {
				if m.disabled.Load() || !m.primary.IsEtcdEnabled() {
					if c.started {
						m.resetActors(c)
					}
				} else if !c.started {
					if err := m.startContext(ctx, c, false); err != nil {
						continue
					}
				}
				c.cluster.Tick()
			}
		}
	}
	count := len(m.inbox)
	for i := range count {
		select {
		case frame := <-m.inbox:
			m.apply(frame)
		default:
			return i > 0
		}
	}
	return count > 0
}

func (m *ServiceDiscoveryModule) Stop() (bool, error) {
	m.cancel()
	resetState := func(c *ClusterContext) {
		m.resetActors(c)
		c.mu.Lock()
		c.snapshots = [snapshotSlotCount]map[uint64]struct{}{}
		c.mu.Unlock()
	}
	resetState(m.primary)
	for _, c := range m.contexts {
		if c != m.primary {
			resetState(c)
		}
	}
	if m.stopped == nil {
		m.stopped = make([]<-chan struct{}, 0, len(m.contexts))
		for i := len(m.contexts) - 1; i >= 0; i-- {
			c := m.contexts[i]
			if cluster := c.GetEtcdCluster(); cluster != nil {
				revoke := true
				if o, ok := m.owner.(interface{ IsCurrentUpgradeMode() bool }); ok {
					revoke = !o.IsCurrentUpgradeMode()
				}
				m.stopped = append(m.stopped, cluster.Close(revoke))
			}
		}
	}
	for _, done := range m.stopped {
		select {
		case <-done:
		default:
			return false, nil
		}
	}
	return true, nil
}

func (m *ServiceDiscoveryModule) Cleanup() {
	_, _ = m.Stop()
	for _, done := range m.stopped {
		<-done
	}
	for i := len(m.contexts) - 1; i >= 0; i-- {
		c := m.contexts[i]
		m.resetActors(c)
		c.Reset()
		if c.closeLogger != nil {
			c.closeLogger()
			c.closeLogger = nil
		}
	}
}

func (m *ServiceDiscoveryModule) Timeout() {
	_, _ = m.Stop()
	for _, c := range m.contexts {
		c.GetEtcdCluster().Abort()
	}
	m.Cleanup()
}

func eventKey(key []byte) (uint64, string) {
	s := string(key)
	if p := strings.LastIndexAny(s, "/\\\\ \t\r\n"); p >= 0 {
		s = s[p+1:]
	}
	p := strings.LastIndexByte(s, '-')
	if p < 0 || p+1 >= len(s) {
		id, _ := strconv.ParseUint(s, 10, 64)
		return id, ""
	}
	id, _ := strconv.ParseUint(s[p+1:], 10, 64)
	return id, s[:p]
}

func (m *ServiceDiscoveryModule) apply(f watchFrame) {
	if m.ctx.Err() != nil {
		return
	}
	f.source.mu.Lock()
	select {
	case <-f.done:
		f.source.mu.Unlock()
		return
	default:
	}
	if f.dir == discoveryDirTopology {
		f.source.topologyHeader = f.data.Header
	} else {
		f.source.discoveryHeader = f.data.Header
	}
	snapshot := f.data.Snapshot
	if snapshot {
		slot := watchSlot(f.dir)
		indices := f.source.snapshots[slot]
		if indices == nil {
			indices = map[uint64]struct{}{}
			f.source.snapshots[slot] = indices
		}
		index := f.streamID

		indices[index] = struct{}{}
		for other := range indices {
			if other < index {
				snapshot = false
				break
			}
		}
	}
	f.source.mu.Unlock()
	var oldNodes map[*etcdcli.EtcdDiscoveryNode]bool
	var oldTopology map[uint64]etcdcli.EtcdDataVersion
	if snapshot {
		if f.dir == discoveryDirTopology {
			oldTopology = map[uint64]etcdcli.EtcdDataVersion{}
			m.mu.RLock()
			for id, e := range m.topology {
				if e.ContextID == f.source.id && !olderRevision(f.data.Header.Revision, e.Version) {
					oldTopology[id] = e.Version
				}
			}
			m.mu.RUnlock()
		} else {
			oldNodes = map[*etcdcli.EtcdDiscoveryNode]bool{}
			for _, n := range m.nodes.GetSortedNodes(nil) {
				if n.GetContextAddr() == f.source.id && !olderRevision(f.data.Header.Revision, n.GetVersion()) {
					oldNodes[n] = true
				}
			}
		}
	}
	if oldTopology != nil {
		m.events.beforeTopology.notify(m)
		defer m.events.afterTopology.notify(m)
	}
	if oldNodes != nil {
		m.events.beforeDiscovery.notify(m)
		defer m.events.afterDiscovery.notify(m)
	}
	for _, e := range f.data.Events {
		key := e.KV.Key
		if len(key) == 0 {
			key = e.PrevKV.Key
		}
		id, name := eventKey(key)
		version := etcdcli.EtcdDataVersion{CreateRevision: max(e.KV.CreateRevision, e.PrevKV.CreateRevision), ModifyRevision: max(e.KV.ModRevision, e.PrevKV.ModRevision), Version: max(e.KV.Version, e.PrevKV.Version)}
		raw := e.KV.Value
		if len(raw) == 0 {
			raw = e.PrevKV.Value
		}
		unmarshal := protojson.UnmarshalOptions{DiscardUnknown: true}
		if f.dir == discoveryDirTopology {
			info := &pb.AtappTopologyInfo{Id: id, Name: name}
			if len(raw) > 0 && unmarshal.Unmarshal(raw, info) != nil {
				continue
			}
			if info.Id == 0 {
				continue
			}
			delete(oldTopology, info.Id)
			m.applyTopology(f.source.id, e.Type, info, version)
			if !f.custom {
				f.source.topologyEvents.notify(TopologyWatchEvent{m, f.source, f.data, e, version, info.Clone()})
			}
			continue
		}
		info := &pb.AtappDiscovery{Id: id, Name: name}
		if len(raw) > 0 && unmarshal.Unmarshal(raw, info) != nil {
			continue
		}
		if info.Id == 0 && info.Name == "" {
			continue
		}
		byID, byName := m.nodes.GetNodeByID(info.Id), m.nodes.GetNodeByName(info.Name)
		delete(oldNodes, byID)
		delete(oldNodes, byName)
		m.applyNode(f.source.id, e.Type, info, version, byID, byName)
		if f.custom {
			continue
		}
		sender := DiscoveryWatchEvent{m, f.source, f.data, e, version, info}
		if f.dir == discoveryDirByID {
			f.source.byID.notify(sender)
		} else {
			f.source.byName.notify(sender)
		}
	}
	for n := range oldNodes {
		m.applyNode(f.source.id, etcdcli.WatchDelete, n.GetDiscoveryInfo().ToMessage(), n.GetVersion(), n, n)
	}
	for id, version := range oldTopology {
		m.applyTopology(f.source.id, etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: id}, version)
	}
}

// Revisions are ordered only within one cluster. Custom watchers can omit them.
func olderRevision(revision int64, current etcdcli.EtcdDataVersion) bool {
	return revision > 0 && revision < current.ModifyRevision
}

func (m *ServiceDiscoveryModule) applyNode(origin uint64, t etcdcli.EtcdWatchEvent, info *pb.AtappDiscovery, v etcdcli.EtcdDataVersion, byID, byName *etcdcli.EtcdDiscoveryNode) {
	if byID == byName && byID != nil && byID.GetContextAddr() != origin {
		return
	}
	// The by_id and by_name streams can deliver the same change at different times.
	for _, n := range []*etcdcli.EtcdDiscoveryNode{byID, byName} {
		if n != nil && n.GetContextAddr() == origin && olderRevision(v.ModifyRevision, n.GetVersion()) {
			return
		}
	}
	if t == etcdcli.WatchDelete {
		if byID != byName &&
			(byID == nil || byID.GetContextAddr() != origin) &&
			(byName == nil || byName.GetContextAddr() != origin) {
			return
		}
		notify := byName
		if notify == nil {
			notify = byID
		}
		if notify != nil {
			m.nodes.ApplyWatchUpdate(nil, info, v, origin)
			// The original DELETE key can match two endpoints even though observers receive one cached node.
			if app, ok := m.owner.(interface{ RemoveEndpoints(uint64, string) }); ok {
				// A lease ending does not invalidate the local loopback connection.
				id, name := info.Id, info.Name
				if id == m.owner.GetId() {
					id = 0
				}
				if name == m.owner.GetAppName() {
					name = ""
				}
				if id != 0 || name != "" {
					app.RemoveEndpoints(id, name)
				}
			} else if app, ok := m.owner.(interface {
				RemoveEndpointByID(uint64)
				RemoveEndpointByName(string)
			}); ok {
				if info.Id != 0 {
					app.RemoveEndpointByID(info.Id)
				}
				if info.Name != "" {
					app.RemoveEndpointByName(info.Name)
				}
			}
			m.notifyDiscovery(t, notify)
		}
		return
	}
	var node *etcdcli.EtcdDiscoveryNode
	if byID == byName {
		node = byID
		if node != nil && node.GetDiscoveryInfo().Equal(info.AsReadonly()) {
			node.UpdateVersion(v, true)
			return
		}
	} else if (byID != nil || info.Id == 0) && (byName != nil || info.Name == "") {
		for _, n := range []*etcdcli.EtcdDiscoveryNode{byID, byName} {
			if n != nil && n.GetContextAddr() == origin && !n.GetDiscoveryInfo().Equal(info.AsReadonly()) {
				node = n
				break
			}
		}
		if node == nil {
			return
		}
	}
	if node == nil {
		node = etcdcli.NewEtcdDiscoveryNode()
	}
	m.nodes.ApplyWatchUpdate(node, info, v, origin)
	m.notifyDiscovery(t, node)
}

func (m *ServiceDiscoveryModule) notifyDiscovery(t etcdcli.EtcdWatchEvent, n *etcdcli.EtcdDiscoveryNode) {
	m.events.nodes.notify(NodeEvent{t, n})
	m.mu.RLock()
	fn := m.onDiscovery
	m.mu.RUnlock()
	if fn != nil {
		fn(t, n)
	}
}

func (m *ServiceDiscoveryModule) applyTopology(origin uint64, t etcdcli.EtcdWatchEvent, info *pb.AtappTopologyInfo, version etcdcli.EtcdDataVersion) {
	if info.Id == 0 {
		return
	}
	m.mu.Lock()
	old, found := m.topology[info.Id]
	if found && (old.ContextID != origin || olderRevision(version.ModifyRevision, old.Version)) {
		m.mu.Unlock()
		return
	}
	if t == etcdcli.WatchDelete {
		if !found {
			m.mu.Unlock()
			return
		}
		info = old.Info
		delete(m.topology, info.Id)
	} else {
		if found {
			next := old.Version
			next.Update(version, true)
			if next == old.Version {
				m.mu.Unlock()
				return
			}
			old.Version = next
			if sameTopology(old.Info.AsReadonly(), info.AsReadonly()) {
				m.topology[info.Id] = old
				m.mu.Unlock()
				return
			}
			old.Info = info
			m.topology[info.Id] = old
		} else {
			m.topology[info.Id] = TopologyStorage{Version: version, ContextID: origin, Info: info}
		}
	}
	fn := m.onTopology
	m.mu.Unlock()
	m.events.peers.notify(TopologyEvent{t, info.Clone(), version})
	if fn != nil {
		fn(t, info.Clone())
	}
}

func (m *ServiceDiscoveryModule) resetActors(c *ClusterContext) {
	c.ResetInternalWatchersAndKeepalives()
}

// ResetContextInternalWatchersAndKeepalives resets internal resources in the primary registry context.
func (m *ServiceDiscoveryModule) ResetContextInternalWatchersAndKeepalives() {
	m.resetActors(m.GetClusterContext())
}

// ResetInternalWatchersAndKeepalives resets this context and permits a later initialization retry.
func (c *ClusterContext) ResetInternalWatchersAndKeepalives() {
	c.started = false
	for i, w := range c.watchers {
		if release := c.releaseWatch[i]; release != nil {
			release()
			c.releaseWatch[i] = nil
		}
		if w != nil {
			w.GetOwner().RemoveWatcher(w)
			c.watchers[i] = nil
		}
	}
	for i, a := range c.internalActors() {
		if a != nil {
			a.GetOwner().RemoveKeepalive(a)
			c.mu.Lock()
			c.actors[i] = nil
			c.mu.Unlock()
		}
	}
}

func (m *ServiceDiscoveryModule) IsDiscoveryEnabled() bool {
	c := m.GetClusterContext()
	return c != nil && c.IsEtcdEnabled() && !m.disabled.Load()
}

func (m *ServiceDiscoveryModule) SetDiscoveryEnabled(enabled bool) { m.disabled.Store(!enabled) }

func (m *ServiceDiscoveryModule) SetMaybeUpdateKeepaliveDiscoveryValue() {
	m.refresh.Or(refreshDiscovery)
}

func (m *ServiceDiscoveryModule) SetMaybeUpdateKeepaliveTopologyValue() {
	m.refresh.Or(refreshTopology)
}

func (m *ServiceDiscoveryModule) SetMaybeUpdateKeepaliveDiscoveryArea() {
	m.refresh.Or(refreshArea)
}

func (m *ServiceDiscoveryModule) SetMaybeUpdateKeepaliveDiscoveryMetadata() {
	m.refresh.Or(refreshMetadata)
}

func (m *ServiceDiscoveryModule) GetRawEtcdCtx() *etcdcli.EtcdCluster {
	if c := m.GetClusterContext(); c != nil {
		return c.GetEtcdCluster()
	}
	return nil
}

func (m *ServiceDiscoveryModule) GetLastEtcdEventDiscoveryHeader() etcdcli.EtcdResponseHeader {
	if c := m.GetClusterContext(); c != nil {
		return c.GetLastEtcdEventDiscoveryHeader()
	}
	return etcdcli.EtcdResponseHeader{}
}

func (m *ServiceDiscoveryModule) GetLastEtcdEventTopologyHeader() etcdcli.EtcdResponseHeader {
	if c := m.GetClusterContext(); c != nil {
		return c.GetLastEtcdEventTopologyHeader()
	}
	return etcdcli.EtcdResponseHeader{}
}

func (c *ClusterContext) GetLastEtcdEventDiscoveryHeader() etcdcli.EtcdResponseHeader {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.discoveryHeader
}

func (c *ClusterContext) GetLastEtcdEventTopologyHeader() etcdcli.EtcdResponseHeader {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.topologyHeader
}

func (m *ServiceDiscoveryModule) GetConfigurePath() string {
	if c := m.GetClusterContext(); c != nil {
		return c.GetConfigurePath()
	}
	return etcdRootPath
}

func (m *ServiceDiscoveryModule) AddKeepaliveActor(value, path string) *etcdcli.EtcdKeepalive {
	if value == "" {
		var err error
		value, err = encodeRecord(m.owner.PackDiscovery())
		if err != nil {
			return nil
		}
	}
	if c := m.GetClusterContext(); c != nil {
		return c.AddKeepaliveActor(value, path)
	}
	return nil
}

func (m *ServiceDiscoveryModule) AddWatcher(path, end string, fn func(etcdcli.WatchResponse)) *etcdcli.EtcdWatcher {
	if c := m.GetClusterContext(); c != nil {
		return c.AddWatcher(path, end, fn)
	}
	return nil
}

func (m *ServiceDiscoveryModule) EnableDiscovery() { m.disabled.Store(false) }

func (m *ServiceDiscoveryModule) DisableDiscovery() {
	if m.IsDiscoveryEnabled() {
		m.disabled.Store(true)
	}
}

type DiscoveryWatchEvent struct {
	Module   *ServiceDiscoveryModule
	Context  *ClusterContext
	Response etcdcli.WatchResponse
	Event    etcdcli.WatchEvent
	Version  etcdcli.EtcdDataVersion
	Info     *pb.AtappDiscovery
}
type TopologyWatchEvent struct {
	Module   *ServiceDiscoveryModule
	Context  *ClusterContext
	Response etcdcli.WatchResponse
	Event    etcdcli.WatchEvent
	Version  etcdcli.EtcdDataVersion
	Info     *pb.AtappTopologyInfo
}

func (c *ClusterContext) AddDiscoveryWatcherByIDCallback(fn func(DiscoveryWatchEvent)) func() {
	return c.byID.add(fn)
}

func (c *ClusterContext) AddDiscoveryWatcherByNameCallback(fn func(DiscoveryWatchEvent)) func() {
	return c.byName.add(fn)
}

func (c *ClusterContext) AddTopologyWatcherCallback(fn func(TopologyWatchEvent)) func() {
	return c.topologyEvents.add(fn)
}

func (m *ServiceDiscoveryModule) initSlotWatcher(c *ClusterContext, slot discoverySlot) error {
	if c == nil {
		c = m.GetClusterContext()
	}
	if c == nil {
		return types.EN_ATAPP_ERR_NOT_INITED
	}
	c.mu.Lock()
	if c.watchers[slot] != nil {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	dir := slot.directory()
	cb, release := m.watchWrapper(c, dir, false)
	w := c.AddWatcher(c.GetConfigurePath()+dir, etcdcli.RangeEndPrefix, cb)
	if w == nil {
		release()
		return fmt.Errorf("create etcd watcher for %s failed", dir)
	}
	c.mu.Lock()
	c.releaseWatch[slot] = release
	c.watchers[slot] = w
	c.mu.Unlock()
	return nil
}

func (m *ServiceDiscoveryModule) initSlotKeepalive(c *ClusterContext, slot discoverySlot, value string) (*etcdcli.EtcdKeepalive, error) {
	if c == nil {
		c = m.GetClusterContext()
	}
	if c == nil {
		return nil, types.EN_ATAPP_ERR_NOT_INITED
	}
	if value == "" {
		var err error
		if slot == discoverySlotTopology {
			value, err = encodeRecord(m.owner.PackTopology())
		} else {
			value, err = encodeRecord(m.owner.PackDiscovery())
		}
		if err != nil {
			return nil, err
		}
	}
	if existing := c.internalActors()[slot]; existing != nil {
		existing.SetValue(value)
		return existing, nil
	}
	dir := slot.directory()
	actor := c.AddKeepaliveActor(value, discoveryKey(m.owner, c.GetConfigurePath()+dir))
	if actor == nil {
		return nil, fmt.Errorf("create etcd keepalive for %s failed", dir)
	}
	c.mu.Lock()
	c.actors[slot] = actor
	c.mu.Unlock()
	return actor, nil
}

func (m *ServiceDiscoveryModule) InitTopologyWatcher(c *ClusterContext) error {
	return m.initSlotWatcher(c, discoverySlotTopology)
}

func (m *ServiceDiscoveryModule) InitDiscoveryWatcherByID(c *ClusterContext) error {
	return m.initSlotWatcher(c, discoverySlotByID)
}

func (m *ServiceDiscoveryModule) InitDiscoveryWatcherByName(c *ClusterContext) error {
	return m.initSlotWatcher(c, discoverySlotByName)
}

func (m *ServiceDiscoveryModule) InitTopologyKeepalive(c *ClusterContext, value string) (*etcdcli.EtcdKeepalive, error) {
	return m.initSlotKeepalive(c, discoverySlotTopology, value)
}

func (m *ServiceDiscoveryModule) InitDiscoveryKeepaliveByID(c *ClusterContext, value string) (*etcdcli.EtcdKeepalive, error) {
	return m.initSlotKeepalive(c, discoverySlotByID, value)
}

func (m *ServiceDiscoveryModule) InitDiscoveryKeepaliveByName(c *ClusterContext, value string) (*etcdcli.EtcdKeepalive, error) {
	return m.initSlotKeepalive(c, discoverySlotByName, value)
}

func (m *ServiceDiscoveryModule) AddDiscoveryWatcherByIDCallback(c *ClusterContext, fn func(DiscoveryWatchEvent)) (func(), error) {
	if c == nil {
		c = m.GetClusterContext()
	}
	if err := m.InitDiscoveryWatcherByID(c); err != nil {
		return func() {}, err
	}
	return c.AddDiscoveryWatcherByIDCallback(fn), nil
}

func (m *ServiceDiscoveryModule) AddDiscoveryWatcherByNameCallback(c *ClusterContext, fn func(DiscoveryWatchEvent)) (func(), error) {
	if c == nil {
		c = m.GetClusterContext()
	}
	if err := m.InitDiscoveryWatcherByName(c); err != nil {
		return func() {}, err
	}
	return c.AddDiscoveryWatcherByNameCallback(fn), nil
}

func (m *ServiceDiscoveryModule) AddTopologyWatcherCallback(c *ClusterContext, fn func(TopologyWatchEvent)) (func(), error) {
	if c == nil {
		c = m.GetClusterContext()
	}
	if err := m.InitTopologyWatcher(c); err != nil {
		return func() {}, err
	}
	return c.AddTopologyWatcherCallback(fn), nil
}

func discoveryKey(app DiscoveryOwner, prefix string) string {
	return fmt.Sprintf("%s/%s-%d", prefix, app.GetAppName(), app.GetId())
}

func GetDiscoveryByIDWatcherPath(path string) string { return path + discoveryDirByID }

func GetDiscoveryByNameWatcherPath(path string) string { return path + discoveryDirByName }

func GetTopologyWatcherPath(path string) string { return path + discoveryDirTopology }

func GetDiscoveryByIDPath(app DiscoveryOwner, path string) string {
	return discoveryKey(app, GetDiscoveryByIDWatcherPath(path))
}

func GetDiscoveryByNamePath(app DiscoveryOwner, path string) string {
	return discoveryKey(app, GetDiscoveryByNameWatcherPath(path))
}

func GetTopologyPath(app DiscoveryOwner, path string) string {
	return discoveryKey(app, GetTopologyWatcherPath(path))
}

type TopologyStorage struct {
	Version   etcdcli.EtcdDataVersion
	ContextID uint64
	Info      *pb.AtappTopologyInfo
}

func (m *ServiceDiscoveryModule) GetTopologyInfoSet() map[uint64]TopologyStorage {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[uint64]TopologyStorage, len(m.topology))
	for id, entry := range m.topology {
		out[id] = TopologyStorage{entry.Version, entry.ContextID, entry.Info.Clone()}
	}
	return out
}

func (m *ServiceDiscoveryModule) GetConfigure() *pb.AtappEtcd {
	if m.owner != nil {
		return m.owner.GetConfig().ConfigPb.GetEtcd().Clone()
	}
	return m.GetClusterContext().GetConfigure()
}

func (c *ClusterContext) RemoveKeepaliveActor(a *etcdcli.EtcdKeepalive) bool {
	if a == nil {
		return false
	}
	c.mu.Lock()
	cluster := c.cluster
	for i, actor := range c.actors {
		if actor == a {
			c.actors[i] = nil
		}
	}
	c.mu.Unlock()
	return cluster != nil && cluster.RemoveKeepalive(a)
}

func (m *ServiceDiscoveryModule) RemoveKeepaliveActor(a *etcdcli.EtcdKeepalive) bool {
	return m.GetClusterContext().RemoveKeepaliveActor(a)
}

func (c *ClusterContext) GetEtcdModule() *EtcdModule { return &c.EtcdModule }

func (c *ClusterContext) internalActors() [discoverySlotCount]*etcdcli.EtcdKeepalive {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.actors
}

func (c *ClusterContext) CheckKeepaliveActorStartSuccess(ctx context.Context) bool {
	actors := c.internalActors()
	return c.EtcdModule.CheckKeepaliveActorStartSuccess(ctx, actors[:]...)
}

func watchSlot(dir string) snapshotSlot {
	if dir == discoveryDirTopology {
		return snapshotSlotTopology
	}
	return snapshotSlotDiscovery
}

// Each watcher may deliver updates. The earliest registered watcher with a snapshot owns reconciliation.
func (m *ServiceDiscoveryModule) watchWrapper(c *ClusterContext, dir string, custom bool) (func(etcdcli.WatchResponse), func()) {
	if c == nil {
		c = m.GetClusterContext()
	}
	id := c.watchSerial.Add(1)
	done := make(chan struct{})
	receive := func(response etcdcli.WatchResponse) {
		select {
		case <-m.ctx.Done():
		case <-done:
		case m.inbox <- watchFrame{source: c, dir: dir, streamID: id, data: response, custom: custom, done: done}:
		}
	}
	return receive, sync.OnceFunc(func() {
		close(done)
		c.mu.Lock()
		delete(c.snapshots[watchSlot(dir)], id)
		c.mu.Unlock()
	})
}

func (m *ServiceDiscoveryModule) CreateDiscoveryWatcherCallbackListWrapper(c *ClusterContext) (func(etcdcli.WatchResponse), func()) {
	return m.watchWrapper(c, customDiscoveryWatch, true)
}

func (m *ServiceDiscoveryModule) CreateTopologyWatcherCallbackListWrapper(c *ClusterContext) (func(etcdcli.WatchResponse), func()) {
	return m.watchWrapper(c, discoveryDirTopology, true)
}
