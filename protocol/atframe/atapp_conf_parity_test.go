package atframe

import (
	"crypto/sha256"
	"fmt"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// protoc --descriptor_set_out=cpp-atapp.protoset atframe/atapp_conf.proto, C++ ed588cd.
func TestCppConfigureDescriptor(t *testing.T) {
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(File_atframe_atapp_conf_proto)}}
	if path := os.Getenv("ATAPP_TEST_CPP_PROTOSET"); path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var reference descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(b, &reference); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(set, &reference) {
			t.Fatal("Go schema differs from the C++ descriptor, including field options")
		}
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	const reference = "d85bca0e96d8b2815027897b69df4d4fe4b4c1d623719571aeaf4dbeecbe5955"
	if got := fmt.Sprintf("%x", sha256.Sum256(b)); got != reference {
		t.Fatalf("C++ schema fingerprint %s, got %s", reference, got)
	}
}
