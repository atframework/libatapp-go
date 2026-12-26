package connectors

import (
	"context"
	"strings"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	bus "github.com/atframework/libatbus-go"
	ec "github.com/atframework/libatbus-go/error_code"
	bt "github.com/atframework/libatbus-go/types"
)

const commandPollInterval = 4 * time.Millisecond

// Equal priorities preserve the first matching listen address.
const (
	commandPriorityUnsupported = iota
	commandPriorityDNS
	commandPriorityIPv4
	commandPriorityATCP
	commandPriorityLocal
)

func commandAddressPriority(scheme string) int {
	switch scheme {
	case SchemeUnix, SchemePipe:
		return commandPriorityLocal
	case SchemeATCP, SchemeIPv6:
		return commandPriorityATCP
	case SchemeIPv4:
		return commandPriorityIPv4
	case SchemeDNS:
		return commandPriorityDNS
	default:
		return commandPriorityUnsupported
	}
}

func commandAddress(listen []string) string {
	best, addr := commandPriorityUnsupported, ""
	for _, candidate := range listen {
		scheme, _, _ := strings.Cut(candidate, ":")
		rank := commandAddressPriority(strings.ToLower(scheme))
		if rank > best {
			best, addr = rank, candidate
		}
	}
	return addr
}

type commandReply struct {
	sequence uint64
	data     [][]byte
}

func newCommandResponseHandler(target bt.BusIdType, opts *bt.NodeSendDataOptions, sent *bool, replies chan<- commandReply) bt.NodeOnCustomCommandResponseFunc {
	return func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, from bt.BusIdType, data [][]byte, sequence uint64) bt.ErrorType {
		if !*sent || from != target || sequence != opts.GetSequence() {
			return ec.EN_ATBUS_ERR_SUCCESS
		}
		out := make([][]byte, len(data))
		for i, part := range data {
			out[i] = append([]byte(nil), part...)
		}
		select {
		case replies <- commandReply{sequence, out}:
		default:
		}
		return ec.EN_ATBUS_ERR_SUCCESS
	}
}

// RunCommand drives a temporary node with id zero until it receives the matching reply.
func RunCommand(ctx context.Context, id uint64, conf *pb.AtappConfigure, args []string) ([][]byte, error) {
	addr := commandAddress(conf.GetBus().GetListen())
	if addr == "" {
		return nil, NoAvailableAddress
	}
	cfg := nodeConfig(ctx, conf)
	cfg.UpstreamAddress = ""
	n, rc := bus.CreateNode(0, &cfg)
	if rc != ec.EN_ATBUS_ERR_SUCCESS {
		return nil, Code(rc)
	}
	defer n.Reset()
	replies := make(chan commandReply, 1)
	target := bt.BusIdType(id)
	var opts bt.NodeSendDataOptions
	sent := false
	n.SetEventHandleOnCustomCommandResponse(newCommandResponseHandler(target, &opts, &sent, replies))
	if rc = n.Start(); rc != ec.EN_ATBUS_ERR_SUCCESS {
		return nil, Code(rc)
	}
	rc = n.Connect(addr)
	if rc != ec.EN_ATBUS_ERR_SUCCESS {
		return nil, Code(rc)
	}
	raw := make([][]byte, len(args))
	for i, s := range args {
		raw[i] = []byte(s)
	}
	ticker := time.NewTicker(commandPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-replies:
			if sent && r.sequence == opts.GetSequence() {
				return r.data, nil
			}
		case now := <-ticker.C:
			n.Proc(now)
			if !sent && n.GetEndpoint(target) != nil {
				rc = n.SendCustomCommandWithOptions(target, raw, &opts)
				if rc != ec.EN_ATBUS_ERR_SUCCESS {
					return nil, Code(rc)
				}
				sent = true
			}
		}
	}
}
