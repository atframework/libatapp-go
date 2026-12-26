package libatapp

import (
	"strings"

	log "github.com/atframework/atframe-utils-go/log"
	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	libatapp_types "github.com/atframework/libatapp-go/types"
	bt "github.com/atframework/libatbus-go/types"
	"google.golang.org/protobuf/proto"
)

func (app *AppInstance) GetBusInheritedLabelsHash() uint64 {
	return app.runtimeConfig().inheritedLabelsHash
}

func (app *AppInstance) GetAtbusConnector() *connectors.ConnectorAtbus { return &app.transport.bus }

func (app *AppInstance) GetLoopbackConnector() *connectors.ConnectorLoopback {
	return &app.transport.loop
}

func (app *AppInstance) GetGlobalDiscovery() *etcdcli.EtcdDiscoverySet {
	return app.discovery.GetGlobalDiscoverySet()
}

func (app *AppInstance) GetTopologyRegistry() bt.TopologyRegistry {
	return app.transport.bus.GetTopologyRegistry()
}

func (app *AppInstance) GetTopologyPeer(id uint64) bt.TopologyPeer {
	if r := app.GetTopologyRegistry(); r != nil {
		return r.GetPeer(bt.BusIdType(id))
	}
	return nil
}

func (app *AppInstance) GetTopologyRelation(id uint64) (bt.TopologyRelationType, bt.TopologyPeer) {
	if r := app.GetTopologyRegistry(); r != nil {
		return r.GetRelation(bt.BusIdType(app.GetId()), bt.BusIdType(id))
	}
	return bt.TopologyRelationType_Invalid, nil
}

func (app *AppInstance) GetTopologyPolicyRule() bt.TopologyPolicyRule {
	return app.transport.bus.GetTopologyPolicyRule()
}

func (app *AppInstance) EnableFallbackToAtbusConnector() {
	app.SetFlag(libatapp_types.AppFlagDisableAtbusFallback, false)
}

func (app *AppInstance) DisableFallbackToAtbusConnector() {
	app.SetFlag(libatapp_types.AppFlagDisableAtbusFallback, true)
}

func (app *AppInstance) IsFallbackToAtbusConnectorEnabled() bool {
	return !app.CheckFlag(libatapp_types.AppFlagDisableAtbusFallback)
}

func (app *AppInstance) GetAddressType(addr string) connectors.AddressType {
	scheme, _, _ := strings.Cut(addr, ":")
	t := &app.transport
	t.mu.RLock()
	c, _ := t.protocols[strings.ToLower(scheme)].(interface {
		GetAddressType(string) connectors.AddressType
	})
	t.mu.RUnlock()
	if c == nil {
		// Classify simplex advertisements without registering unsupported listeners.
		if flags := t.bus.GetAddressType(addr); flags&connectors.AddressSimplex != 0 {
			return flags
		}
		return 0
	}
	return c.GetAddressType(addr)
}

// GetMetadata returns a zero-copy view of the current snapshot.
func (app *AppInstance) GetMetadata() pb.Readonly_AtappMetadata {
	return app.PackDiscovery().GetMetadata()
}

// GetArea returns a zero-copy view of the current snapshot.
func (app *AppInstance) GetArea() pb.Readonly_AtappArea {
	return app.PackDiscovery().GetArea()
}

// UpdateMetadata edits a private copy with an initialized Labels map. The callback
// may read snapshots but must not call UpdateMetadata, UpdateArea or reload.
func (app *AppInstance) UpdateMetadata(edit func(*pb.AtappMetadata)) {
	if edit != nil {
		app.updateDiscovery(edit, nil)
	}
}

// UpdateArea edits a private copy. The callback has the same restrictions as UpdateMetadata.
func (app *AppInstance) UpdateArea(edit func(*pb.AtappArea)) {
	if edit != nil {
		app.updateDiscovery(nil, edit)
	}
}

func (app *AppInstance) updateDiscovery(editMetadata func(*pb.AtappMetadata), editArea func(*pb.AtappArea)) {
	// Serialize the entire read-modify-write with reload. Readers and the bus
	// can still use the published snapshot while the callback runs.
	app.loadMu.Lock()
	changed := false
	defer func() {
		app.loadMu.Unlock()
		if changed {
			app.refreshSelfEndpoint()
		}
	}()

	old := app.localDiscovery().discovery
	metadata, area, runtime := old.Metadata, old.Area, old.Runtime
	if editMetadata != nil {
		draft := metadata.Clone()
		draft.MutableLabels()
		editMetadata(draft)
		if proto.Equal(metadata, draft) {
			return
		}
		// Callers may retain the draft or assign their own map to Labels.
		metadata = draft.Clone()
		if metadata.Name != old.Metadata.Name {
			runtime = &pb.AtappDiscoveryRuntime{StatefulPodIndex: statefulPodIndex(metadata.Name)}
		}
	} else {
		if area == nil {
			area = &pb.AtappArea{}
		}
		draft := area.Clone()
		editArea(draft)
		if proto.Equal(area, draft) {
			return
		}
		area = draft.Clone()
	}

	// A listener, version or upstream change may have happened during the edit.
	c := &app.transport.local
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.current.Load()
	d := app.newDiscoveryRecord(app.runtimeConfig())
	d.Metadata, d.Area, d.Runtime = metadata, area, runtime
	d.Listen, d.Gateways = current.discovery.Listen, current.discovery.Gateways
	c.publish(&localDiscoverySnapshot{
		discovery: d, topology: current.topology, listenVersion: current.listenVersion,
	})
	changed = true
	if editMetadata != nil {
		app.discovery.SetMaybeUpdateKeepaliveDiscoveryMetadata()
	} else {
		app.discovery.SetMaybeUpdateKeepaliveDiscoveryArea()
	}
}

// OpenEtcdLogger loads the first category of atapp.etcd.log for one cluster.
func (app *AppInstance) OpenEtcdLogger() (*log.Logger, string, func(), error) {
	var cfg pb.AtappLog
	if err := app.LoadLogConfigByPath(&cfg, configEtcdLogPath, envEtcdLogPrefix, nil, ""); err != nil {
		return nil, "", nil, err
	}
	if len(cfg.Category) == 0 {
		return nil, "", nil, nil
	}
	level := cfg.Level
	cfg.Level = libatapp_types.LogLevelDebug
	cfg.Category = cfg.Category[:1]
	cat := cfg.Category[0]
	cat.Index = 0
	for _, sink := range cat.Sink {
		filter := sink.MutableLevel()
		if filter.Min == "" {
			filter.Min = libatapp_types.LogLevelDebug
		}
		if filter.Max == "" {
			filter.Max = libatapp_types.LogLevelFatal
		}
	}
	appLog, err := app.InitLog(&cfg)
	if err != nil {
		return nil, "", nil, err
	}
	return appLog.loggers[0], level, appLog.close, nil
}
