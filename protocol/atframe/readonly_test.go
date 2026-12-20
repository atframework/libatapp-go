package atframe_test

import (
	"testing"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestReadonlyOwnership(t *testing.T) {
	src := &pb.AtappDiscovery{
		Metadata: &pb.AtappMetadata{Name: "pod-7", Labels: map[string]string{"role": "api"}},
		Area:     &pb.AtappArea{ZoneId: 7},
		Listen:   []string{"local"},
		Gateways: []*pb.AtappGateway{{Address: "gateway"}},
	}
	owned := src.ToReadonly()
	src.Metadata.Labels["role"] = "worker"
	src.Listen[0] = "new"
	src.Gateways[0].Address = "next"
	borrowed := src.AsReadonly()
	require.True(t, borrowed == src.AsReadonly())
	require.True(t, borrowed.GetMetadata() == src.Metadata.AsReadonly())
	require.True(t, borrowed.GetGateways().At(0) == src.Gateways[0].AsReadonly())
	require.False(t, borrowed.Equal(owned))
	role, ok := owned.GetMetadata().GetLabels().Get("role")
	require.True(t, ok)
	require.Equal(t, "api", role)
	require.Equal(t, "local", owned.GetListen().At(0))
	require.Equal(t, "gateway", owned.GetGateways().At(0).GetAddress())

	// Editing a returned protobuf or its reflective representation cannot change the view.
	borrowed.ToMessage().Metadata.Labels["role"] = "edited"
	borrowed.GetArea().ReadonlyProtoReflect().Interface().(*pb.AtappArea).ZoneId = 99
	borrowed.GetGateways().At(0).CloneMessage().Address = "edited"
	require.Equal(t, "worker", src.Metadata.Labels["role"])
	require.Equal(t, uint64(7), borrowed.GetArea().GetZoneId())
	require.Equal(t, "next", src.Gateways[0].Address)
	opts := protojson.MarshalOptions{UseProtoNames: true}
	got, err := borrowed.MarshalProtoJSON(opts)
	require.NoError(t, err)
	want, err := opts.Marshal(src)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
}

func TestReadonlyContainers(t *testing.T) {
	var empty *pb.AtappDiscovery
	require.True(t, empty.ToReadonly().IsNil())
	require.True(t, empty.AsReadonly().GetArea().IsNil())
	require.Zero(t, empty.AsReadonly().GetMetadata().GetLabels().Len())
	_, ok := empty.AsReadonly().GetListen().Get(0)
	require.False(t, ok)

	data := &pb.AtbusTopologyLabelData{Value: []string{"a", "b"}}
	rule := (&pb.AtbusTopologyRule{MatchLabel: map[string]*pb.AtbusTopologyLabelData{
		"zone": data, "empty": nil,
	}}).AsReadonly()
	labels := rule.GetMatchLabel()
	require.Equal(t, 2, labels.Len())
	missing, ok := labels.Get("unknown")
	require.False(t, ok)
	require.True(t, missing.IsNil())
	absent, ok := labels.Get("empty")
	require.True(t, ok)
	require.True(t, absent.IsNil())
	zone, ok := labels.Get("zone")
	require.True(t, ok)
	require.True(t, zone == data.AsReadonly())
	values := zone.GetValue()
	require.Equal(t, 2, values.Len())
	_, ok = values.Get(-1)
	require.False(t, ok)
	_, ok = values.Get(values.Len())
	require.False(t, ok)
	require.Panics(t, func() { values.At(2) })
	var visited int
	labels.Range(func(string, pb.Readonly_AtbusTopologyLabelData) bool {
		visited++
		return false
	})
	require.Equal(t, 1, visited)
	for i, v := range values.All() {
		require.Equal(t, data.Value[i], v)
	}
	require.Zero(t, testing.AllocsPerRun(100, func() {
		total := 0
		for _, item := range rule.GetMatchLabel().All() {
			for _, v := range item.GetValue().All() {
				total += len(v)
			}
		}
		if total != 2 {
			t.Fatal("unexpected nested values")
		}
	}))
}

func TestReadonlyOneof(t *testing.T) {
	file := &pb.AtappLogSinkFile{FlushInterval: &durationpb.Duration{Seconds: 10}}
	sink := &pb.AtappLogSink{Backend: &pb.AtappLogSink_LogBackendFile{LogBackendFile: file}}
	view := sink.AsReadonly()
	require.Equal(t, sink.GetBackendOneofCase(), view.GetBackendOneofCase())
	require.Equal(t, sink.GetBackendTypeID(), view.GetBackendTypeID())
	require.True(t, view.GetLogBackendSyslog().IsNil())
	require.True(t, view.GetLogBackendFile() == file.AsReadonly())
	// Well-known types do not have generated views and must be detached.
	view.GetLogBackendFile().GetFlushInterval().Seconds = 20
	require.Equal(t, int64(10), file.FlushInterval.Seconds)
}
