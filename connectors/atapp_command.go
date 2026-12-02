package connectors

import (
	"context"
	"runtime"
	"strings"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	bus "github.com/atframework/libatbus-go"
	bt "github.com/atframework/libatbus-go/types"
)

func commandAddress(listen []string) string {
	ranks := map[string]int{"shm": 5, "unix": 4, "pipe": 4, "atcp": 3, "ipv6": 3, "ipv4": 2, "dns": 1}
	best, addr := 0, ""
	for _, candidate := range listen {
		scheme, _, _ := strings.Cut(candidate, ":")
		rank := ranks[strings.ToLower(scheme)]
		if rank > best && (runtime.GOOS != "windows" || rank != 5 || best == 0) {
			best, addr = rank, candidate
		}
	}
	return addr
}

// RunCommand drives a temporary node with id zero until it receives the matching reply.
func RunCommand(ctx context.Context, id uint64, conf *pb.AtappConfigure, args []string) ([][]byte, error) {
	addr := commandAddress(conf.GetBus().GetListen())
	if addr == "" {
		return nil, Code(-1802)
	}
	cfg := nodeConfig(ctx, conf)
	cfg.UpstreamAddress = ""
	n, rc := bus.CreateNode(0, &cfg)
	if rc != 0 {
		return nil, Code(rc)
	}
	defer n.Reset()
	type reply struct {
		sequence uint64
		data     [][]byte
	}
	replies := make(chan reply, 1)
	n.SetEventHandleOnCustomCommandResponse(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, _ bt.BusIdType, data [][]byte, seq uint64) bt.ErrorType {
		out := make([][]byte, len(data))
		for i, part := range data {
			out[i] = append([]byte(nil), part...)
		}
		select {
		case replies <- reply{seq, out}:
		default:
		}
		return 0
	})
	if rc = n.Start(); rc != 0 {
		return nil, Code(rc)
	}
	target := bt.BusIdType(id)
	if strings.HasPrefix(strings.ToLower(addr), "shm:") {
		ep := n.CreateEndpoint(target, n.GetHostname(), n.GetPid())
		if ep == nil {
			return nil, NoConnection
		}
		if rc = n.AddEndpoint(ep); rc == 0 {
			rc = n.ConnectWithEndpoint(addr, ep)
		}
	} else {
		rc = n.Connect(addr)
	}
	if rc != 0 {
		return nil, Code(rc)
	}
	raw := make([][]byte, len(args))
	for i, s := range args {
		raw[i] = []byte(s)
	}
	ticker := time.NewTicker(4 * time.Millisecond)
	defer ticker.Stop()
	var opts bt.NodeSendDataOptions
	sent := false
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
				if rc != 0 {
					return nil, Code(rc)
				}
				sent = true
			}
		}
	}
}
