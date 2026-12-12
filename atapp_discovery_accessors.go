package libatapp

import (
	log "github.com/atframework/atframe-utils-go/log"
	"strings"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/atframework/libatapp-go/types"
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

func (app *AppInstance) GetMetadata() *pb.AtappMetadata {
	return app.runtimeConfig().pb.GetMetadata().Clone()
}
func (app *AppInstance) GetArea() *pb.AtappArea { return app.runtimeConfig().pb.GetArea().Clone() }

// Runtime changes update the published discovery value while retaining the loaded configuration.
func (app *AppInstance) changeDiscoveryConfig(fn func(*pb.AtappConfigure) bool) {
	for {
		prev := app.liveConfig.Load()
		var next runtimeConfig
		if prev != nil {
			next = *prev
		} else {
			next = app.runtimeConfig()
		}
		next.pb = next.pb.Clone()
		if !fn(next.pb) {
			return
		}
		if app.liveConfig.CompareAndSwap(prev, &next) {
			app.discovery.SetMaybeUpdateKeepaliveDiscoveryValue()
			return
		}
	}
}
func (app *AppInstance) changeMetadata(fn func(*pb.AtappMetadata)) {
	app.changeDiscoveryConfig(func(cfg *pb.AtappConfigure) bool {
		before := cfg.GetMetadata()
		m := before.Clone()
		fn(m)
		cfg.Metadata = m
		return !proto.Equal(before, m)
	})
}
func (app *AppInstance) SetAPIVersion(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.ApiVersion = v })
}
func (app *AppInstance) SetKind(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.Kind = v })
}
func (app *AppInstance) SetGroup(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.Group = v })
}
func (app *AppInstance) SetMetadataScope(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.Scope = v })
}
func (app *AppInstance) SetMetadataName(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.Name = v })
}
func (app *AppInstance) SetMetadataNamespaceName(v string) {
	app.changeMetadata(func(m *pb.AtappMetadata) { m.NamespaceName = v })
}
func (app *AppInstance) SetMetadataLabel(k, v string) {
	if k != "" {
		app.changeMetadata(func(m *pb.AtappMetadata) {
			if m.Labels == nil {
				m.Labels = map[string]string{}
			}
			m.Labels[k] = v
		})
	}
}
func (app *AppInstance) SetArea(area *pb.AtappArea) {
	app.changeDiscoveryConfig(func(cfg *pb.AtappConfigure) bool {
		if proto.Equal(cfg.Area, area) {
			return false
		}
		if area == nil {
			cfg.Area = nil
		} else {
			cfg.Area = area.Clone()
		}
		return true
	})
}

// OpenEtcdLogger loads the first category of atapp.etcd.log for one cluster.
func (app *AppInstance) OpenEtcdLogger() (*log.Logger, string, func(), error) {
	var cfg pb.AtappLog
	if err := app.LoadLogConfigByPath(&cfg, "atapp.etcd.log", "ATAPP_ETCD_LOG", nil, ""); err != nil {
		return nil, "", nil, err
	}
	if len(cfg.Category) == 0 {
		return nil, "", nil, nil
	}
	level := cfg.Level
	cfg.Level = "debug"
	cfg.Category = cfg.Category[:1]
	cat := cfg.Category[0]
	cat.Index = 0
	for _, sink := range cat.Sink {
		filter := sink.MutableLevel()
		if filter.Min == "" {
			filter.Min = "debug"
		}
		if filter.Max == "" {
			filter.Max = "fatal"
		}
	}
	appLog, err := app.InitLog(&cfg)
	if err != nil {
		return nil, "", nil, err
	}
	return appLog.loggers[0], level, appLog.close, nil
}
