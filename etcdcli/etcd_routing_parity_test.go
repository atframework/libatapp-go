package etcdcli

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

// Digests from libatapp df6b7f6, over every (ID, hash.first, hash.second) in traversal order.
func TestCppRoutingVectors(t *testing.T) {
	expected := [2][8]string{
		{"800b1712c0ca6c18660be756eefafaa4e75f15fd6cf222179febf3477497cdab", "10c5f935e86f11d7c3dccef2a8b675eb729c6a0de8acc74c757b865c981fe5b7", "24fc332fba7e18e6329c673f13fa25bde3d59f234e5d6d95eac7b749700070d3", "24fc332fba7e18e6329c673f13fa25bde3d59f234e5d6d95eac7b749700070d3", "de95d2b667e41ec1724d87386c17197859aa067476fb3a4a0e3dfce18bbf380c", "e367c44d2729bb0ba66849d47e695c81f92474189921a0fb3188800ab6c5f901", "62503d5b26349408ae007a602b6db61304df6adeb0a83deefe20a75ffbedbcde", "62503d5b26349408ae007a602b6db61304df6adeb0a83deefe20a75ffbedbcde"},
		{"9e0e89f7dd3a01e9fc7a9dd1793c524a2b3e29c8b3cb8e49d72ceaf30315fe2f", "da4b7d3aa457e3b02a6388479dbfb033d632301078e36a4646faa8df4f5985ad", "9901a6cc7d2defbfd071f671bb7d661b5853c024ff3c923b4a57054d3378bc8f", "9901a6cc7d2defbfd071f671bb7d661b5853c024ff3c923b4a57054d3378bc8f", "65235cae7c5d0c478ea8566f50c692e106283b2bb1dbe459115974bc88a48e49", "a5340e19a7a386f172530acbb288daadfeb7f2e261ee0bb11914ebf7bc717020", "aec5e772a2880a9693f0d74038561995b7f82a08caa76d696f4d05bdc66ab3b4", "aec5e772a2880a9693f0d74038561995b7f82a08caa76d696f4d05bdc66ab3b4"},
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
	out := make([]NodeHash, 4096)
	for i, rule := range []*pb.AtappMetadata{nil, {Group: "odd"}} {
		key := set.GetNodeHashByConsistentHash(idBytes(123456789), rule)
		for mode, want := range expected[i] {
			n := set.LowerBoundNodeHashByConsistentHash(out, key, rule, SearchMode(mode))
			sum := sha256.New()
			for _, v := range out[:n] {
				_, _ = fmt.Fprintf(sum, "%d %016x %016x\n", v.Node.GetDiscoveryInfo().Id, v.HashCode[0], v.HashCode[1])
			}
			if got := fmt.Sprintf("%x", sum.Sum(nil)); got != want {
				t.Errorf("rule %d mode %d: %d points returned %s, want %s", i, mode, n, got, want)
			}
		}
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
