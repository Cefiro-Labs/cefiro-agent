package resourcepolicy

import (
	"fmt"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"google.golang.org/protobuf/proto"
)

// WriteEffect is what a Kubernetes write payload does, whatever payload
// carries it (docs/specs/kubernetes-writes.md, "Generic writes v2").
type WriteEffect int

const (
	// EffectApply is a server-side apply of a manifest.
	EffectApply WriteEffect = iota + 1
	// EffectCreate is a create-only manifest: never an upsert.
	EffectCreate
	// EffectPatch is a JSON, merge or strategic patch of one object.
	EffectPatch
	// EffectDelete is a delete of one object, by name or pinned to its UID.
	EffectDelete
)

const (
	originEditor  = v1.WriteOrigin_WRITE_ORIGIN_EDITOR
	originFeature = v1.WriteOrigin_WRITE_ORIGIN_FEATURE
)

// Write is a Kubernetes write payload reduced to its effect. A legacy payload
// and the generic payload that replaces it reduce to the same Write, so both
// get one scope check and one execution path.
type Write struct {
	Effect WriteEffect
	// Origin is EDITOR for the generic editor routes and FEATURE for Cefiro's
	// own features. Every legacy payload is a feature write.
	Origin v1.WriteOrigin
	// Legacy is set when the payload is one of the five legacy write payloads.
	Legacy bool
	// Manifest is the YAML of an apply or create.
	Manifest string
	// Patch is the request of a patch. It may be nil (an empty payload).
	Patch *v1.UpdateResourceRequest
	// Delete names the object of a delete and whether to force it. It may be
	// nil (a guarded payload without a resource).
	Delete *v1.DeleteResourceRequest
	// Guarded is a delete pinned to ExpectedUID (and ExpectedResourceVersion
	// when set). A guarded delete without a UID is refused by its handler.
	Guarded                 bool
	ExpectedUID             string
	ExpectedResourceVersion string
}

// KubernetesWrite reduces a command to its Kubernetes write, when it carries
// one of the apply, create, patch or delete payloads, legacy or generic.
func KubernetesWrite(cmd *v1.Command) (Write, bool) {
	switch payload := cmd.GetPayload().(type) {
	case *v1.Command_ApplyYamlRequest:
		return Write{Effect: EffectApply, Origin: originFeature, Legacy: true, Manifest: payload.ApplyYamlRequest.GetYaml()}, true
	case *v1.Command_CreateYamlRequest:
		return Write{Effect: EffectCreate, Origin: originFeature, Legacy: true, Manifest: payload.CreateYamlRequest.GetYaml()}, true
	case *v1.Command_UpdateResourceRequest:
		return Write{Effect: EffectPatch, Origin: originFeature, Legacy: true, Patch: payload.UpdateResourceRequest}, true
	case *v1.Command_DeleteResourceRequest:
		return Write{Effect: EffectDelete, Origin: originFeature, Legacy: true, Delete: payload.DeleteResourceRequest}, true
	case *v1.Command_DeleteResourceIfUidRequest:
		r := payload.DeleteResourceIfUidRequest
		return Write{Effect: EffectDelete, Origin: originFeature, Legacy: true, Delete: r.GetResource(), Guarded: true,
			ExpectedUID: r.GetExpectedUid(), ExpectedResourceVersion: r.GetExpectedResourceVersion()}, true
	case *v1.Command_GenericApplyYamlRequest:
		r := payload.GenericApplyYamlRequest
		effect := EffectApply
		if r.GetCreateOnly() {
			effect = EffectCreate
		}
		return Write{Effect: effect, Origin: r.GetOrigin(), Manifest: r.GetYaml()}, true
	case *v1.Command_GenericUpdateResourceRequest:
		r := payload.GenericUpdateResourceRequest
		return Write{Effect: EffectPatch, Origin: r.GetOrigin(), Patch: r}, true
	case *v1.Command_GenericDeleteResourceRequest:
		r := payload.GenericDeleteResourceRequest
		return Write{Effect: EffectDelete, Origin: r.GetOrigin(), Delete: r,
			Guarded:     r.GetExpectedUid() != "" || r.GetExpectedResourceVersion() != "",
			ExpectedUID: r.GetExpectedUid(), ExpectedResourceVersion: r.GetExpectedResourceVersion()}, true
	}
	return Write{}, false
}

// ValidateEditorWrite is the generic editor's policy for a Kubernetes write:
// RefuseListManifest and ValidateGenericManifest for an apply or create,
// ValidateGenericPatch for a patch and ValidateGenericDeletion for a delete,
// plus an editor patch or delete that names no object and a forced delete.
// The agent checks it before any handler (docs/specs/kubernetes-writes.md,
// criterion 12). Of these validators, the API's generic delete route applies
// ValidateGenericDeletion before it dispatches; since OD-6 retired the
// generic apply and update routes the API sends no other editor write, and
// the agent still applies the whole policy to any it receives. A feature
// write passes: the write scope bounds it (ValidateCommandScope).
func ValidateEditorWrite(w Write) error {
	if w.Origin != originEditor {
		return nil
	}
	switch w.Effect {
	case EffectApply, EffectCreate:
		if err := RefuseListManifest(w.Manifest); err != nil {
			return err
		}
		return ValidateGenericManifest(w.Manifest)
	case EffectPatch:
		if w.Patch == nil {
			return fmt.Errorf("missing generic patch")
		}
		if err := ValidateTargetShape(w.Patch.GetGroup(), w.Patch.GetApiVersion(), w.Patch.GetKind()); err != nil {
			return err
		}
		return ValidateGenericPatch(w.Patch.GetGroup(), w.Patch.GetKind(), w.Patch.GetPatchType(), w.Patch.GetPatchData())
	case EffectDelete:
		if err := editorDeleteForce(w.Delete); err != nil {
			return err
		}
		if err := ValidateTargetShape(w.Delete.GetGroup(), w.Delete.GetApiVersion(), w.Delete.GetKind()); err != nil {
			return err
		}
		return ValidateGenericDeletion(w.Delete.GetGroup(), w.Delete.GetKind())
	}
	return fmt.Errorf("unknown write effect %d", w.Effect)
}

// LegacyPayloadType names the legacy payload of a command, or "" when it
// carries none. The agent counts legacy writes by this name: the payload's
// full oneof field name (commandpolicy.PayloadType with its "_request"), as
// kubernetes-writes criterion 47 pins it.
func LegacyPayloadType(cmd *v1.Command) string {
	if w, ok := KubernetesWrite(cmd); ok && w.Legacy {
		return commandpolicy.PayloadType(cmd) + "_request"
	}
	return ""
}

// GenericWireCommand re-expresses a legacy write as the generic payload with
// origin FEATURE, for an agent that advertised generic-writes-v2. Every other
// field of the command is kept. It returns false, and the caller keeps the
// legacy payload, for any other command and for a legacy write the generic
// payload cannot carry unchanged: a guarded delete without a resource or a
// UID, which the agent refuses either way.
func GenericWireCommand(cmd *v1.Command) (*v1.Command, bool) {
	w, ok := KubernetesWrite(cmd)
	if !ok || !w.Legacy || (w.Effect == EffectPatch && w.Patch == nil) ||
		(w.Effect == EffectDelete && (w.Delete == nil || w.ExpectedUID == "" && w.Guarded)) {
		return cmd, false
	}
	out := proto.Clone(cmd).(*v1.Command)
	switch w.Effect {
	case EffectApply, EffectCreate:
		out.Payload = &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{
			Yaml: w.Manifest, CreateOnly: w.Effect == EffectCreate, Origin: originFeature}}
	case EffectPatch:
		r := proto.Clone(w.Patch).(*v1.UpdateResourceRequest)
		r.Origin = originFeature
		out.Payload = &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: r}
	case EffectDelete:
		r := proto.Clone(w.Delete).(*v1.DeleteResourceRequest)
		r.ExpectedUid, r.ExpectedResourceVersion, r.Origin = "", "", originFeature
		if w.Guarded {
			r.ExpectedUid, r.ExpectedResourceVersion = w.ExpectedUID, w.ExpectedResourceVersion
		}
		out.Payload = &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: r}
	}
	return out, true
}

// LegacyWireCommand is the inverse of GenericWireCommand: a FEATURE-origin
// generic write as the legacy payload it replaces. Any other command is
// returned unchanged. The agent fingerprints commands in this form, so one
// command ID delivered once in each form (an agent upgraded between two
// deliveries) is the same command to its ledger, records written by an older
// agent included.
func LegacyWireCommand(cmd *v1.Command) *v1.Command {
	w, ok := KubernetesWrite(cmd)
	if !ok || w.Legacy || w.Origin != originFeature || (w.Effect == EffectPatch && w.Patch == nil) || (w.Effect == EffectDelete && w.Delete == nil) {
		return cmd
	}
	out := proto.Clone(cmd).(*v1.Command)
	switch w.Effect {
	case EffectApply:
		out.Payload = &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: w.Manifest}}
	case EffectCreate:
		out.Payload = &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: w.Manifest}}
	case EffectPatch:
		r := proto.Clone(w.Patch).(*v1.UpdateResourceRequest)
		r.Origin = originEditor
		out.Payload = &v1.Command_UpdateResourceRequest{UpdateResourceRequest: r}
	case EffectDelete:
		r := proto.Clone(w.Delete).(*v1.DeleteResourceRequest)
		r.ExpectedUid, r.ExpectedResourceVersion, r.Origin = "", "", originEditor
		if w.Guarded {
			out.Payload = &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
				Resource: r, ExpectedUid: w.ExpectedUID, ExpectedResourceVersion: w.ExpectedResourceVersion}}
		} else {
			out.Payload = &v1.Command_DeleteResourceRequest{DeleteResourceRequest: r}
		}
	}
	return out
}

// CanonicalizeWirePatch replaces, in cmd, the data of a patch payload
// (legacy or generic) with its canonical re-encoding, so the agent, an older
// one that forwards the bytes it gets included, sends Kubernetes the patch
// the API's guards judged (docs/specs/kubernetes-writes.md, criterion 50). It
// refuses a patch without one reading and leaves any other command as it is.
// The stream owner calls it on its own copy of the command.
func CanonicalizeWirePatch(cmd *v1.Command) error {
	w, ok := KubernetesWrite(cmd)
	if !ok || w.Effect != EffectPatch || w.Patch == nil {
		return nil
	}
	canonical, err := CanonicalPatch(w.Patch.GetPatchType(), w.Patch.GetPatchData())
	if err != nil {
		return fmt.Errorf("%w (%w)", err, ErrOutsideCommandScope)
	}
	w.Patch.PatchData = canonical
	return nil
}

// ErrWireOnlyWriteField refuses, at the API's dispatch, a command that
// already carries a generic-writes-v2 field. Only the stream owner sets them
// (GenericWireCommand); a request body decoded into a payload never may.
var ErrWireOnlyWriteField = fmt.Errorf("generic-writes-v2 fields are set only by the transport: %w", ErrOutsideCommandScope)

// ValidateAPIWriteFields refuses a command entering the API's dispatch with
// any generic-writes-v2 field set (origin, create_only, expected UID or
// resourceVersion on a delete), on any write payload.
func ValidateAPIWriteFields(cmd *v1.Command) error {
	var apply *v1.ApplyYamlRequest
	var update *v1.UpdateResourceRequest
	var deletion *v1.DeleteResourceRequest
	switch payload := cmd.GetPayload().(type) {
	case *v1.Command_ApplyYamlRequest:
		apply = payload.ApplyYamlRequest
	case *v1.Command_CreateYamlRequest:
		apply = payload.CreateYamlRequest
	case *v1.Command_GenericApplyYamlRequest:
		apply = payload.GenericApplyYamlRequest
	case *v1.Command_UpdateResourceRequest:
		update = payload.UpdateResourceRequest
	case *v1.Command_GenericUpdateResourceRequest:
		update = payload.GenericUpdateResourceRequest
	case *v1.Command_DeleteResourceRequest:
		deletion = payload.DeleteResourceRequest
	case *v1.Command_GenericDeleteResourceRequest:
		deletion = payload.GenericDeleteResourceRequest
	case *v1.Command_DeleteResourceIfUidRequest:
		deletion = payload.DeleteResourceIfUidRequest.GetResource()
	}
	if apply.GetCreateOnly() || apply.GetOrigin() != originEditor || update.GetOrigin() != originEditor ||
		deletion.GetOrigin() != originEditor || deletion.GetExpectedUid() != "" || deletion.GetExpectedResourceVersion() != "" {
		return ErrWireOnlyWriteField
	}
	return nil
}
