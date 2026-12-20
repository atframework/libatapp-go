package libatapp

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/atframework/libatapp-go/connectors"
	types "github.com/atframework/libatapp-go/types"
	"google.golang.org/protobuf/encoding/protojson"
)

// Registry commands only access discovery state. Node callbacks run inside libatbus Proc.
func (app *AppInstance) discoveryCommand(argv []string) ([]string, connectors.Code) {
	if len(argv) == 0 {
		return nil, types.EN_ATAPP_ERR_COMMAND_IS_NULL
	}
	m := app.discovery
	switch argv[0] {
	case "enable-discovery":
		if m.IsDiscoveryEnabled() {
			return []string{"Service discovery context is already enabled, skip command."}, connectors.OK
		}
		m.EnableDiscovery()
		if !m.IsDiscoveryEnabled() {
			return []string{"Service discovery context can not be enabled, maybe need configure etcd.hosts."}, connectors.OK
		}
		return []string{"Service discovery context is enabled now."}, connectors.OK
	case "disable-discovery":
		if !m.IsDiscoveryEnabled() {
			return []string{"Service discovery context is already disabled, skip command."}, connectors.OK
		}
		m.DisableDiscovery()
		return []string{"Service discovery context is disabled now."}, connectors.OK
	case "list-discovery":
		nodes := m.GetGlobalDiscovery().GetSortedNodes(nil)
		var start, end uint64
		if len(argv) > 1 {
			start, _ = strconv.ParseUint(argv[1], 10, 64)
		}
		if len(argv) > 2 {
			end, _ = strconv.ParseUint(argv[2], 10, 64)
		}
		if end == 0 || end > uint64(len(nodes)) {
			end = uint64(len(nodes))
		}
		var out []string
		for i := start; i < end; i++ {
			n := nodes[i]
			data, err := n.GetDiscoveryInfo().MarshalProtoJSON(protojson.MarshalOptions{UseProtoNames: true})
			if err != nil {
				return nil, connectors.InvalidParams
			}
			h := n.GetNameHash()
			status := "OFF"
			if n.GetOnDestroy() != nil {
				status = "ON"
			}
			out = append(out, fmt.Sprintf("node -> private data: %#x, destroy event: %s, hash: %016x%016x, %s", n.GetPrivateDataUPtr(), status, h[0], h[1], data))
		}
		return out, connectors.OK
	case "stop":
		app.upgradeMode.Store(slices.Contains(argv[1:], "--upgrade"))
		_ = app.Stop()
		return nil, connectors.OK
	case "reload":
		app.upgradeMode.Store(slices.Contains(argv[1:], "--upgrade"))
		app.reloadRequested.Store(true)
		return nil, connectors.OK
	default:
		if app.commandManager == nil {
			return nil, connectors.InvalidParams
		}
		lines, err := app.commandManager.ExecuteCommandWithResponse(app, argv[0], argv[1:])
		if err == nil {
			return lines, connectors.OK
		}
		var code connectors.Code
		if errors.As(err, &code) {
			return lines, code
		}
		return lines, connectors.InvalidParams
	}
}
