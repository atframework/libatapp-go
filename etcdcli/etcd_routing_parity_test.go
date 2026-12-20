package etcdcli

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

// C++ XXH3-128 reference digests over every (ID, high64, low64) in traversal order.
func TestCppRoutingVectors(t *testing.T) {
	expected := [2][8]string{
		{
			"a0b59020483ffa8a1c9e91a68fcda398d18b1a2f3462a9df02938d0f8e6331b2",
			"28f210c438938587e5c35dcf33e54acea82c2ef98cd078019817da780a4608da",
			"c03004081c6d8692c542aad112b48530fd90d74317afc7a182c9befd145d00fd",
			"c03004081c6d8692c542aad112b48530fd90d74317afc7a182c9befd145d00fd",
			"57861da703ff87b075e41083b84809257d5822201e5aa5f71992e51999ffc9ca",
			"e7812bce0006dde8a820140a3aa774de386ed7e4fc9998357ed7c2605f541d05",
			"70e232aab0e48d93b7f4629b3e7ee337667407b4f4319aaa50f16da70e0195c4",
			"70e232aab0e48d93b7f4629b3e7ee337667407b4f4319aaa50f16da70e0195c4",
		},
		{
			"6fda98f07279d4a3b8e4be8dc7b0a4c42d59bf48cc93a8f72ec229f119ea49a9",
			"d057bbb94aa88c3eeb2cbd31f874d0d5fa1b0c3ff28b5acffd603c50a8d6c03f",
			"0f8b624ec7f87979578d9eed2837cfde22041406234924a6b40bcb09fc99ce91",
			"24a9547ab073af72d17d3914242f11cf948e3652cddfe995c6707760c390e01d",
			"b1090621f8030ef7d22b12fff52c638e744ee6fff20bee4c53297ce146f7dfbe",
			"b9e1d8d48e123a865ceaf552adad2c7447a5caf5ae174a6589653f66bab63473",
			"4fce7a1b3692f73364d2f3e53bfaa433754167bfcaf3c6124df284defd96b32d",
			"0c0dd82248af3601711f5466aba330ec486f9bf744d2feefe1ed1a87c907822c",
		},
	}
	var set EtcdDiscoverySet
	for id := uint64(1); id <= 32; id++ {
		group := "even"
		if id%2 == 1 {
			group = "odd"
		}
		n := NewEtcdDiscoveryNode()
		n.CopyFrom(&pb.AtappDiscovery{Id: id, Name: fmt.Sprintf("route-%d", id), Metadata: &pb.AtappMetadata{Group: group}}, EtcdDataVersion{}, 1)
		set.AddNode(n)
	}
	if got := set.GetNodeByID(1).GetNameHash(); got != [2]uint64{0x8519cbadb005495a, 0x4c997df07e3b4244} {
		t.Errorf("route-1 name hash = %016x", got)
	}
	out := make([]NodeHash, 4096)
	for i, rule := range []*pb.AtappMetadata{nil, {Group: "odd"}} {
		key := set.GetNodeHashByConsistentHash(idBytes(123456789), rule)
		for mode, want := range expected[i] {
			n := set.LowerBoundNodeHashByConsistentHash(out, key, rule, SearchMode(mode))
			sum := sha256.New()
			for _, v := range out[:n] {
				_, _ = fmt.Fprintf(sum, "%d %016x %016x\n", v.Node.GetDiscoveryInfo().GetId(), v.HashCode[0], v.HashCode[1])
			}
			if got := fmt.Sprintf("%x", sum.Sum(nil)); got != want {
				t.Errorf("rule %d mode %d: %d points returned %s, want %s", i, mode, n, got, want)
			}
		}
	}
}

func TestDiscoverySortedBoundsRespectPodOrder(t *testing.T) {
	// ID 3 follows ID 5 in both the full and filtered pod order.
	var set EtcdDiscoverySet
	rule := &pb.AtappMetadata{Group: "blue"}
	for pod, id := range []uint64{1, 5, 3} {
		info := &pb.AtappDiscovery{Id: id, Name: fmt.Sprint(id), Runtime: &pb.AtappDiscoveryRuntime{StatefulPodIndex: int32(pod)}}
		if pod != 0 {
			info.Metadata = rule
		}
		n := NewEtcdDiscoveryNode()
		n.CopyFrom(info, EtcdDataVersion{}, 1)
		set.AddNode(n)
	}
	for _, filter := range []*pb.AtappMetadata{nil, rule} {
		nodes := set.GetSortedNodes(filter)
		for i, n := range nodes {
			info := n.GetDiscoveryInfo()
			for _, name := range []string{"", info.GetName()} {
				lo := set.LowerBoundSortedNodes(info.GetId(), name, filter)
				hi := set.UpperBoundSortedNodes(info.GetId(), name, filter)
				if lo != i || hi != i+1 {
					t.Errorf("ID %d name %q: got [%d,%d), want [%d,%d)", info.GetId(), name, lo, hi, i, i+1)
				}
			}
		}
	}
	// Missing IDs have no pod index. Use the first qualifying node in traversal order.
	if set.LowerBoundSortedNodes(4, "", nil) != 1 || set.UpperBoundSortedNodes(6, "", nil) != 3 {
		t.Error("incorrect insertion position for an unknown ID")
	}
	// Name-only records still have a pod key, even with a zero bus ID.
	n := NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Name: "last", Runtime: &pb.AtappDiscoveryRuntime{StatefulPodIndex: 3}}, EtcdDataVersion{}, 1)
	set.AddNode(n)
	if set.LowerBoundSortedNodes(0, "last", nil) != 3 || set.UpperBoundSortedNodes(0, "last", nil) != 4 {
		t.Error("name-only lookup ignored the pod index")
	}
}

func TestDiscoveryEmptyMetadataIndex(t *testing.T) {
	var set EtcdDiscoverySet
	rule := &pb.AtappMetadata{Group: "blue"}
	if set.GetNodeByRoundRobin(rule) != nil || set.MetadataIndexSize() != 1 {
		t.Fatal("missing empty metadata index")
	}
	node := NewEtcdDiscoveryNode()
	node.CopyFrom(&pb.AtappDiscovery{Id: 1, Metadata: rule}, EtcdDataVersion{}, 1)
	set.AddNode(node)
	if set.MetadataIndexSize() != 0 || set.GetNodeByConsistentHashString("key", rule) != node {
		t.Fatal("adding a matching node did not invalidate the empty index")
	}
}

func FuzzConsistentHashSelection(f *testing.F) {
	f.Add([]byte("test"), uint8(7))
	f.Add([]byte{0xff, 0}, uint8(0))
	var set EtcdDiscoverySet
	for id := uint64(1); id <= 4; id++ {
		n := NewEtcdDiscoveryNode()
		n.CopyFrom(&pb.AtappDiscovery{Id: id, Name: fmt.Sprint(id)}, EtcdDataVersion{}, 1)
		set.AddNode(n)
	}
	f.Fuzz(func(t *testing.T, key []byte, mode uint8) {
		start := set.GetNodeHashByConsistentHash(key, nil)
		if start.Node != set.GetNodeByConsistentHash(bytes.Clone(key), nil) {
			t.Fatal("unstable owner")
		}
		var out [32]NodeHash
		n := set.LowerBoundNodeHashByConsistentHash(out[:], start, nil, SearchMode(mode&7))
		if n > len(out) || n < 1 {
			t.Fatal(n)
		}
		if SearchMode(mode)&SearchUniqueNode != 0 {
			seen := map[*EtcdDiscoveryNode]bool{}
			for _, point := range out[:n] {
				if seen[point.Node] {
					t.Fatal("duplicate")
				}
				seen[point.Node] = true
			}
		}
	})
}

func TestReadonlyIngressGateways(t *testing.T) {
	node := NewEtcdDiscoveryNode()
	if !node.NextIngressGateway().IsNil() {
		t.Fatal("unexpected gateway on empty node")
	}
	node.CopyFrom(&pb.AtappDiscovery{
		Listen:   []string{"a", "b"},
		Metadata: &pb.AtappMetadata{Scope: "local", NamespaceName: "test"},
	}, EtcdDataVersion{}, 1)
	first := node.NextIngressGateway()
	if first.GetAddress() != "a" || first.GetMatchScope() != "local" || first.GetMatchNamespaces().At(0) != "test" {
		t.Fatal("missing fallback gateway fields")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		for gateway := range node.IngressGateways {
			if gateway.GetAddress() == "" {
				t.Fatal("empty gateway")
			}
		}
	}); allocs != 0 {
		t.Fatalf("ingress iteration allocated %v times", allocs)
	}
	if node.NextIngressGateway().GetAddress() != "b" || node.NextIngressGateway() != first {
		t.Fatal("iteration disturbed the cursor or recreated a gateway")
	}
	node.CopyFrom(&pb.AtappDiscovery{Gateways: []*pb.AtappGateway{{Address: "c"}}}, EtcdDataVersion{}, 1)
	if node.NextIngressGateway() != node.GetDiscoveryInfo().GetGateways().At(0) || first.GetAddress() != "a" {
		t.Fatal("gateway views do not match their discovery revisions")
	}
}
