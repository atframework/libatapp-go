package libatapp

import (
	"encoding/binary"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

type EtcdDiscoveryNode = etcdcli.EtcdDiscoveryNode
type EtcdDiscoverySet = etcdcli.EtcdDiscoverySet
type EtcdDataVersion = etcdcli.EtcdDataVersion
type Endpoint = connectors.Endpoint
type ConnectionHandle = connectors.ConnectionHandle
type Connector = connectors.Connector

// A nil set selects the application's global discovery index.
func (app *AppInstance) routingSet(set *EtcdDiscoverySet) *EtcdDiscoverySet {
	if set != nil {
		return set
	}
	return app.discovery.GetGlobalDiscoverySet()
}
func (app *AppInstance) sendSelected(n *EtcdDiscoveryNode, msg *Message, rule *pb.AtappMetadata) error {
	if n == nil {
		return connectors.NodeNotFound
	}
	if msg == nil {
		return connectors.InvalidParams
	}
	copy := *msg
	copy.ProtocolMetadata = rule
	err := app.SendMessageToNode(n, &copy)
	msg.Sequence = copy.Sequence
	return err
}
func (app *AppInstance) SendMessageByRoundRobin(msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	return app.sendSelected(app.routingSet(set).GetNodeByRoundRobin(rule), msg, rule)
}
func (app *AppInstance) SendMessageByRandom(msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	return app.sendSelected(app.routingSet(set).GetNodeByRandom(rule), msg, rule)
}
func (app *AppInstance) SendMessageByConsistentHash(key []byte, msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	return app.sendSelected(app.routingSet(set).GetNodeByConsistentHash(key, rule), msg, rule)
}
func (app *AppInstance) SendMessageByConsistentHashString(key string, msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	return app.SendMessageByConsistentHash([]byte(key), msg, rule, set)
}
func (app *AppInstance) SendMessageByConsistentHashUint64(key uint64, msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	const routingKeyBytes = 8
	var data [routingKeyBytes]byte
	binary.LittleEndian.PutUint64(data[:], key)
	return app.SendMessageByConsistentHash(data[:], msg, rule, set)
}
func (app *AppInstance) SendMessageByConsistentHashInt64(key int64, msg *Message, rule *pb.AtappMetadata, set *EtcdDiscoverySet) error {
	return app.SendMessageByConsistentHashUint64(uint64(key), msg, rule, set)
}
