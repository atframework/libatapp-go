package etcdcli

import (
	"cmp"
	"encoding/binary"
	types "github.com/atframework/libatapp-go/types"
	"math/rand/v2"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/zeebo/xxh3"
	"google.golang.org/protobuf/proto"
)

type EtcdDataVersion struct{ CreateRevision, ModifyRevision, Version int64 }

func (v *EtcdDataVersion) Update(next EtcdDataVersion, upgrade bool) {
	if !upgrade {
		*v = next
		return
	}
	if next.CreateRevision > v.CreateRevision {
		v.CreateRevision = next.CreateRevision
		v.Version = next.Version
	}
	if next.ModifyRevision > v.ModifyRevision {
		v.ModifyRevision = next.ModifyRevision
		v.Version = next.Version
	}
	v.Version = max(v.Version, next.Version)
}

type EtcdDiscoveryNode struct {
	mu        sync.RWMutex
	info      *pb.AtappDiscovery
	version   EtcdDataVersion
	contextID uint64
	nameHash  [hashWordCount]uint64
	ingress   int
	gateways  []*pb.AtappGateway
	withdrawn bool
	local     bool
	types.PrivateData
	onDestroy func(*EtcdDiscoveryNode)
	allocated bool
}

// NewEtcdDiscoveryNode creates a node whose destruction hook also runs on garbage collection.
func NewEtcdDiscoveryNode() *EtcdDiscoveryNode { return &EtcdDiscoveryNode{allocated: true} }

// NewLocalDiscoveryNode shares an immutable record with its publisher.
// The publisher must never modify info or its nested fields after this call.
func NewLocalDiscoveryNode(info *pb.AtappDiscovery) *EtcdDiscoveryNode {
	return &EtcdDiscoveryNode{
		allocated: true, local: true, info: info,
		gateways: ingressGateways(info), nameHash: hash([]byte(info.GetName()), HashSeed),
	}
}

func (n *EtcdDiscoveryNode) SetOnDestroy(fn func(*EtcdDiscoveryNode)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.allocated {
		if n.onDestroy == nil && fn != nil {
			runtime.SetFinalizer(n, (*EtcdDiscoveryNode).Close)
		}
		if n.onDestroy != nil && fn == nil {
			runtime.SetFinalizer(n, nil)
		}
	}
	n.onDestroy = fn
}
func (n *EtcdDiscoveryNode) GetOnDestroy() func(*EtcdDiscoveryNode) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.onDestroy
}
func (n *EtcdDiscoveryNode) ResetOnDestroy() { n.SetOnDestroy(nil) }

// Close invokes the current hook once. Call it when deterministic release is required.
func (n *EtcdDiscoveryNode) Close() {
	n.mu.Lock()
	fn := n.onDestroy
	if fn != nil && n.allocated {
		runtime.SetFinalizer(n, nil)
	}
	n.onDestroy = nil
	n.mu.Unlock()
	if fn != nil {
		fn(n)
	}
}

// CopyFrom replaces a watch record. Local snapshots are immutable and ignore writes.
func (n *EtcdDiscoveryNode) CopyFrom(info *pb.AtappDiscovery, version EtcdDataVersion, contextID uint64) {
	if n.local {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.info = info.Clone()
	n.gateways = ingressGateways(n.info)
	n.nameHash = hash([]byte(n.info.Name), HashSeed)
	n.version = version
	n.contextID = contextID
	n.withdrawn = false
}

// GetDiscoveryInfo returns a zero-copy view of one revision. CopyFrom replaces
// the record, so the view remains valid after subsequent updates.
func (n *EtcdDiscoveryNode) GetDiscoveryInfo() pb.Readonly_AtappDiscovery {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.info.AsReadonly()
}

// GetRoutingKey reads the key and revision together. Withdrawn nodes remain
// readable by DELETE observers but cannot create new outbound connections.
func (n *EtcdDiscoveryNode) GetRoutingKey() (id uint64, name string, version EtcdDataVersion, active bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.info.GetId(), n.info.GetName(), n.version, !n.withdrawn
}

func (n *EtcdDiscoveryNode) GetVersion() EtcdDataVersion {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.version
}
func (n *EtcdDiscoveryNode) UpdateVersion(v EtcdDataVersion, upgrade bool) {
	if n.local {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.version.Update(v, upgrade)
}
func (n *EtcdDiscoveryNode) GetContextAddr() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.contextID
}
func (n *EtcdDiscoveryNode) GetIngressSize() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.gateways)
}
func (n *EtcdDiscoveryNode) ResetIngressIndex() { n.mu.Lock(); n.ingress = 0; n.mu.Unlock() }
func (n *EtcdDiscoveryNode) NextIngressGateway() pb.Readonly_AtappGateway {
	n.mu.Lock()
	defer n.mu.Unlock()
	size := len(n.gateways)
	if size == 0 {
		return pb.Readonly_AtappGateway{}
	}
	n.ingress %= size
	g := n.gateways[n.ingress].AsReadonly()
	n.ingress++
	return g
}

// IngressGateways iterates one discovery revision without sharing the public cursor.
func (n *EtcdDiscoveryNode) IngressGateways(yield func(pb.Readonly_AtappGateway) bool) {
	n.mu.RLock()
	gateways := n.gateways
	n.mu.RUnlock()
	for _, g := range gateways {
		if !yield(g.AsReadonly()) {
			return
		}
	}
}

// Derive fallback gateways once per revision, including namespace filtering.
func ingressGateways(info *pb.AtappDiscovery) []*pb.AtappGateway {
	if len(info.GetGateways()) > 0 {
		return info.Gateways
	}
	var namespaces []string
	if ns := info.GetMetadata().GetNamespaceName(); ns != "" {
		namespaces = []string{ns}
	}
	gateways := make([]*pb.AtappGateway, len(info.GetListen()))
	for i, addr := range info.GetListen() {
		gateways[i] = &pb.AtappGateway{Address: addr, MatchScope: info.Metadata.GetScope(), MatchNamespaces: namespaces}
	}
	return gateways
}

func MatchMetadata(rule, m *pb.AtappMetadata) bool {
	if rule == nil {
		return true
	}
	if rule.ApiVersion != "" && rule.ApiVersion != m.GetApiVersion() ||
		rule.Kind != "" && rule.Kind != m.GetKind() || rule.Group != "" && rule.Group != m.GetGroup() ||
		rule.Scope != "" && rule.Scope != m.GetScope() || rule.Name != "" && rule.Name != m.GetName() ||
		rule.NamespaceName != "" && rule.NamespaceName != m.GetNamespaceName() {
		return false
	}
	for k, v := range rule.Labels {
		if v != "" && m.GetLabels()[k] != v {
			return false
		}
	}
	return true
}

type SearchMode uint8

const (
	SearchAll SearchMode = iota
	SearchCompact
	SearchUniqueNode
	SearchCompactUniqueNode
	SearchNextNode
	SearchNextCompact
	SearchNextUniqueNode
	SearchNextCompactUniqueNode
)

type NodeHash struct {
	Node     *EtcdDiscoveryNode
	HashCode [hashWordCount]uint64
}
type discoveryEntry struct {
	node     *EtcdDiscoveryNode
	info     *pb.AtappDiscovery
	nameHash [hashWordCount]uint64
}
type discoveryIndex struct {
	rule          *pb.AtappMetadata
	nodes         []discoveryEntry
	ring, compact []NodeHash
	cursor        int
}
type EtcdDiscoverySet struct {
	mu      sync.RWMutex
	ids     map[uint64]*EtcdDiscoveryNode
	names   map[string]*EtcdDiscoveryNode
	entries map[*EtcdDiscoveryNode]discoveryEntry
	indexes map[string]*discoveryIndex
}

// HashSeed is libatapp's default LIBATAPP_MACRO_HASH_MAGIC_NUMBER.
const HashSeed = 0x01000193

const (
	hashHighWord = iota
	hashLowWord
	hashWordCount
)

// Changing the number of points remaps keys across the discovery ring.
const hashPointsPerNode = 80

func hash(data []byte, seed uint32) [hashWordCount]uint64 {
	h := xxh3.Hash128Seed(data, uint64(seed))
	return [hashWordCount]uint64{h.Hi, h.Lo}
}
func hashCompare(a, b [hashWordCount]uint64) int {
	if c := cmp.Compare(a[hashHighWord], b[hashHighWord]); c != 0 {
		return c
	}
	return cmp.Compare(a[hashLowWord], b[hashLowWord])
}
func (s *EtcdDiscoverySet) GetNodeByID(id uint64) *EtcdDiscoveryNode {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ids[id]
}
func (s *EtcdDiscoverySet) GetNodeByName(name string) *EtcdDiscoveryNode {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.names[name]
}
func (s *EtcdDiscoverySet) Empty() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries) == 0
}
func (s *EtcdDiscoverySet) MetadataIndexSize() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := len(s.indexes)
	if s.indexes[""] != nil {
		n--
	}
	return n
}
func (s *EtcdDiscoverySet) invalidate(info *pb.AtappDiscovery) {
	for k, idx := range s.indexes {
		if MatchMetadata(idx.rule, info.GetMetadata()) {
			delete(s.indexes, k)
		}
	}
}
func (s *EtcdDiscoverySet) remove(n *EtcdDiscoveryNode) {
	entry, ok := s.entries[n]
	if !ok {
		return
	}
	delete(s.entries, n)
	delete(s.names, entry.info.Name)
	delete(s.ids, entry.info.Id)
	s.invalidate(entry.info)
}
func (s *EtcdDiscoverySet) RemoveNode(n *EtcdDiscoveryNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(n)
}
func (s *EtcdDiscoverySet) RemoveNodeByID(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(s.ids[id])
}
func (s *EtcdDiscoverySet) RemoveNodeByName(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(s.names[name])
}
func (s *EtcdDiscoverySet) AddNode(n *EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addNode(n)
}

// ApplyWatchUpdate publishes a PUT or removes both matches for a DELETE (node == nil).
// Workers may retain a previous selection after it has left the routing indexes.
func (s *EtcdDiscoverySet) ApplyWatchUpdate(node *EtcdDiscoveryNode, info *pb.AtappDiscovery, version EtcdDataVersion, origin uint64) {
	if node != nil && node.local {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	byID, byName := s.ids[info.GetId()], s.names[info.GetName()]
	if byName == byID {
		byName = nil
	}
	for _, old := range []*EtcdDiscoveryNode{byID, byName} {
		if old != nil && old != node {
			if !old.local {
				old.mu.Lock()
				old.version.Update(version, node == nil)
				old.withdrawn = true
				old.mu.Unlock()
			}
			s.remove(old)
		}
	}
	if node != nil {
		node.CopyFrom(info, version, origin)
		s.addNode(node)
	}
}

func (s *EtcdDiscoverySet) addNode(n *EtcdDiscoveryNode) {
	n.mu.RLock()
	info, nameHash := n.info, n.nameHash
	n.mu.RUnlock()
	if info == nil {
		return
	}
	if s.entries == nil {
		s.entries = make(map[*EtcdDiscoveryNode]discoveryEntry)
		s.ids = make(map[uint64]*EtcdDiscoveryNode)
		s.names = make(map[string]*EtcdDiscoveryNode)
	}
	s.remove(n)
	s.remove(s.ids[info.Id])
	s.remove(s.names[info.Name])
	if info.Id == 0 && info.Name == "" {
		return
	}
	if info.Id != 0 {
		s.ids[info.Id] = n
	}
	if info.Name != "" {
		s.names[info.Name] = n
	}
	s.entries[n] = discoveryEntry{n, info, nameHash}
	s.invalidate(info)
}
func (e discoveryEntry) podIndex() int32 { return e.info.Runtime.GetStatefulPodIndex() }

func entryCompare(a, b discoveryEntry) int {
	if c := cmp.Compare(a.podIndex(), b.podIndex()); c != 0 {
		return c
	}
	if c := cmp.Compare(a.info.Id, b.info.Id); c != 0 {
		return c
	}
	if c := hashCompare(a.nameHash, b.nameHash); c != 0 {
		return c
	}
	return strings.Compare(a.info.Name, b.info.Name)
}
func (s *EtcdDiscoverySet) index(rule *pb.AtappMetadata) *discoveryIndex {
	data, _ := proto.MarshalOptions{Deterministic: true}.Marshal(rule)
	key := string(data)
	if idx := s.indexes[key]; idx != nil {
		return idx
	}
	idx := &discoveryIndex{rule: rule.Clone()}
	for _, e := range s.entries {
		if MatchMetadata(rule, e.info.Metadata) {
			idx.nodes = append(idx.nodes, e)
		}
	}
	slices.SortFunc(idx.nodes, entryCompare)
	if s.indexes == nil {
		s.indexes = make(map[string]*discoveryIndex)
	}
	s.indexes[key] = idx
	return idx
}
func (s *EtcdDiscoverySet) GetSortedNodes(rule *pb.AtappMetadata) []*EtcdDiscoveryNode {
	s.mu.Lock()
	defer s.mu.Unlock()
	nodes := s.index(rule).nodes
	out := make([]*EtcdDiscoveryNode, len(nodes))
	for i, e := range nodes {
		out[i] = e.node
	}
	return out
}
func (s *EtcdDiscoverySet) GetNodeByRoundRobin(rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := s.index(rule)
	if len(idx.nodes) == 0 {
		return nil
	}
	n := idx.nodes[idx.cursor].node
	idx.cursor = (idx.cursor + 1) % len(idx.nodes)
	return n
}
func (s *EtcdDiscoverySet) GetNodeByRandom(rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	s.mu.Lock()
	defer s.mu.Unlock()
	nodes := s.index(rule).nodes
	if len(nodes) == 0 {
		return nil
	}
	return nodes[rand.IntN(len(nodes))].node
}
func idBytes(id uint64) []byte { return binary.LittleEndian.AppendUint64(nil, id) }
func (idx *discoveryIndex) buildRing() {
	if idx.ring != nil {
		return
	}
	idx.ring = make([]NodeHash, 0, len(idx.nodes)*hashPointsPerNode)
	for _, e := range idx.nodes {
		key := []byte(e.info.Name)
		if len(key) == 0 {
			key = idBytes(e.info.Id)
		}
		for seed := uint32(0); seed < hashPointsPerNode; seed++ {
			idx.ring = append(idx.ring, NodeHash{e.node, hash(key, seed)})
		}
	}
	// Equal points retain the node ordering used by the C++ comparator.
	slices.SortStableFunc(idx.ring, func(a, b NodeHash) int { return hashCompare(a.HashCode, b.HashCode) })
	for i, p := range idx.ring {
		if i+1 < len(idx.ring) && idx.ring[i+1].Node == p.Node {
			continue
		}
		if i+1 == len(idx.ring) && len(idx.compact) > 0 && idx.compact[0].Node == p.Node {
			continue
		}
		idx.compact = append(idx.compact, p)
	}
}
func (s *EtcdDiscoverySet) LowerBoundNodeHashByConsistentHash(out []NodeHash, key NodeHash, rule *pb.AtappMetadata, mode SearchMode) int {
	if len(out) == 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := s.index(rule)
	idx.buildRing()
	ring := idx.ring
	if mode&SearchCompact != 0 {
		ring = idx.compact
	}
	start := sort.Search(len(ring), func(i int) bool { return hashCompare(ring[i].HashCode, key.HashCode) >= 0 })
	var seen map[*EtcdDiscoveryNode]bool
	if mode&SearchUniqueNode != 0 {
		out = out[:min(len(out), len(idx.nodes))]
		seen = make(map[*EtcdDiscoveryNode]bool)
	}
	count := 0
	for i := 0; i < len(ring) && count < len(out); i++ {
		p := ring[(start+i)%len(ring)]
		if mode&SearchNextNode != 0 && (seen != nil || key.HashCode == p.HashCode) && sameNode(key.Node, p.Node) {
			continue
		}
		if seen != nil {
			if seen[p.Node] {
				continue
			}
			seen[p.Node] = true
		}
		out[count] = p
		count++
	}
	return count
}
func sameNode(a, b *EtcdDiscoveryNode) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	a.mu.RLock()
	ai := a.info
	a.mu.RUnlock()
	b.mu.RLock()
	bi := b.info
	b.mu.RUnlock()
	if ai.GetId() != 0 && bi.GetId() != 0 {
		return ai.Id == bi.Id
	}
	return ai.GetName() == bi.GetName()
}
func (s *EtcdDiscoverySet) GetNodeHashByConsistentHash(key []byte, rule *pb.AtappMetadata) NodeHash {
	point := NodeHash{HashCode: hash(key, HashSeed)}
	var out [1]NodeHash
	if s.LowerBoundNodeHashByConsistentHash(out[:], point, rule, SearchAll) == 0 {
		return point
	}
	return out[0]
}
func (s *EtcdDiscoverySet) GetNodeHashByConsistentHashUint64(key uint64, rule *pb.AtappMetadata) NodeHash {
	return s.GetNodeHashByConsistentHash(idBytes(key), rule)
}
func (s *EtcdDiscoverySet) GetNodeHashByConsistentHashInt64(key int64, rule *pb.AtappMetadata) NodeHash {
	return s.GetNodeHashByConsistentHashUint64(uint64(key), rule)
}
func (s *EtcdDiscoverySet) GetNodeHashByConsistentHashString(key string, rule *pb.AtappMetadata) NodeHash {
	return s.GetNodeHashByConsistentHash([]byte(key), rule)
}
func (s *EtcdDiscoverySet) GetNodeByConsistentHash(key []byte, rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	return s.GetNodeHashByConsistentHash(key, rule).Node
}
func (s *EtcdDiscoverySet) GetNodeByConsistentHashUint64(key uint64, rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	return s.GetNodeByConsistentHash(idBytes(key), rule)
}
func (s *EtcdDiscoverySet) GetNodeByConsistentHashInt64(key int64, rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	return s.GetNodeByConsistentHashUint64(uint64(key), rule)
}
func (s *EtcdDiscoverySet) GetNodeByConsistentHashString(key string, rule *pb.AtappMetadata) *EtcdDiscoveryNode {
	return s.GetNodeByConsistentHash([]byte(key), rule)
}

func (n *EtcdDiscoveryNode) GetNameHash() [hashWordCount]uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.nameHash
}
func (n *EtcdDiscoveryNode) CopyTo(out *pb.AtappDiscovery) {
	if out == nil {
		return
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	out.Reset()
	if n.info != nil {
		proto.Merge(out, n.info)
	}
}
func (n *EtcdDiscoveryNode) CopyKeyTo(out *pb.AtappDiscovery) {
	if out == nil {
		return
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	p := n.info
	out.Id = p.GetId()
	out.Name = p.GetName()
	out.Identity = p.GetIdentity()
	out.HashCode = p.GetHashCode()
	out.TypeName = p.GetTypeName()
	out.TypeId = p.GetTypeId()
	out.Pid = p.GetPid()
	out.Hostname = p.GetHostname()
}

// LowerBoundSortedNodes returns a position in GetSortedNodes with the same metadata.
// An empty name matches by ID alone. A registered key supplies the pod index,
// even if the metadata filter excludes that node.
func (s *EtcdDiscoverySet) LowerBoundSortedNodes(id uint64, name string, rule *pb.AtappMetadata) int {
	return s.bound(id, name, rule, false)
}
func (s *EtcdDiscoverySet) UpperBoundSortedNodes(id uint64, name string, rule *pb.AtappMetadata) int {
	return s.bound(id, name, rule, true)
}
func (s *EtcdDiscoverySet) bound(id uint64, name string, rule *pb.AtappMetadata, upper bool) int {
	h := hash([]byte(name), HashSeed)
	s.mu.Lock()
	defer s.mu.Unlock()
	nodes := s.index(rule).nodes
	node := s.ids[id]
	if id == 0 {
		node = s.names[name]
	}
	target, known := s.entries[node]
	atBound := func(i int) bool {
		e := nodes[i]
		if known && e.podIndex() != target.podIndex() {
			return e.podIndex() > target.podIndex()
		}
		if e.info.Id != id {
			return e.info.Id > id
		}
		if name == "" {
			return !upper
		}
		c := hashCompare(e.nameHash, h)
		if c != 0 {
			return c > 0
		}
		prefix := e.info.Name[:min(len(name), len(e.info.Name))]
		if upper {
			return prefix > name
		}
		return prefix >= name
	}
	// Without a pod key, IDs are ordered only within each pod. Return the
	// first qualifying position in traversal order when several pods exist.
	if !known && len(nodes) > 1 && nodes[0].podIndex() != nodes[len(nodes)-1].podIndex() {
		for i := range nodes {
			if atBound(i) {
				return i
			}
		}
		return len(nodes)
	}
	return sort.Search(len(nodes), atBound)
}
