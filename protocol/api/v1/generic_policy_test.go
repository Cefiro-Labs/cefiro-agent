package v1

import (
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"testing"
)

func TestGenericCommandsCannotDecodeAsLegacyMutations(t *testing.T) {
	file := protodesc.ToFileDescriptorProto((&Command{}).ProtoReflect().Descriptor().ParentFile())
	for _, message := range file.MessageType {
		if message.GetName() != "Command" {
			continue
		}
		fields := message.Field[:0]
		for _, field := range message.Field {
			if (field.GetNumber() < 16 || field.GetNumber() > 18) && field.GetNumber() != 20 && field.GetNumber() != 21 && field.GetNumber() != 22 {
				fields = append(fields, field)
			}
		}
		message.Field = fields
	}
	legacy, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	require.NoError(t, err)
	descriptor := legacy.Messages().ByName("Command")
	for _, cmd := range []*Command{
		{Payload: &Command_VolumeReclaimPolicyRequest{VolumeReclaimPolicyRequest: &VolumeReclaimPolicyRequest{Namespace: "default", ClaimName: "pvc", ExpectedClaimUid: "uid"}}},
		{Payload: &Command_NamespaceOptionsRequest{NamespaceOptionsRequest: &NamespaceOptionsRequest{PageSize: 50}}},
		{Payload: &Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &GuardedDeleteResourceRequest{Resource: &DeleteResourceRequest{Kind: "Pod"}, ExpectedUid: "uid"}}},
		{Payload: &Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &ApplyYamlRequest{Yaml: "anything"}}},
		{Payload: &Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &UpdateResourceRequest{Kind: "Pod"}}},
		{Payload: &Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &DeleteResourceRequest{Kind: "Pod"}}},
	} {
		wire, err := proto.Marshal(cmd)
		require.NoError(t, err)
		old := dynamicpb.NewMessage(descriptor)
		require.NoError(t, proto.Unmarshal(wire, old))
		require.Nil(t, old.WhichOneof(descriptor.Oneofs().ByName("payload")))
	}
}
