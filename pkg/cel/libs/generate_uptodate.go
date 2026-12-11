package libs

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// downstreamUpToDate reports whether an UPDATE of existing with desired would
// leave the stored object as it is, so the write can be skipped.
//
// It compares what an UPDATE replaces: every top-level field outside metadata,
// and the labels, annotations, owner references and finalizers. Server-managed
// metadata (uid, resourceVersion, generation, managedFields, timestamps) is not
// part of the rendered object and is ignored. status is compared only when the
// policy renders one; otherwise it belongs to another controller (and is not
// written through the main resource when the kind has a status subresource).
//
// The comparison is exact. A field the API server defaults, which the policy
// does not render, makes the objects differ, and the downstream is written as
// before. So the check never skips a write that would change the object.
func downstreamUpToDate(desired, existing *unstructured.Unstructured) bool {
	if desired == nil || existing == nil {
		return false
	}
	if !maps.Equal(desired.GetLabels(), existing.GetLabels()) ||
		!maps.Equal(desired.GetAnnotations(), existing.GetAnnotations()) ||
		!slices.Equal(desired.GetFinalizers(), existing.GetFinalizers()) {
		return false
	}
	desiredOwners, existingOwners := desired.GetOwnerReferences(), existing.GetOwnerReferences()
	if len(desiredOwners) != 0 || len(existingOwners) != 0 {
		if !equality.Semantic.DeepEqual(desiredOwners, existingOwners) {
			return false
		}
	}
	_, rendersStatus := desired.Object["status"]
	content := func(obj *unstructured.Unstructured) map[string]any {
		out := make(map[string]any, len(obj.Object))
		for k, v := range obj.Object {
			if k == "metadata" || (k == "status" && !rendersStatus) {
				continue
			}
			out[k] = v
		}
		return out
	}
	// JSON encoding normalises the value types: CEL renders numbers that the
	// API returns with a different Go type (int64 vs float64), and map key
	// order is sorted.
	desiredJSON, err := json.Marshal(content(desired))
	if err != nil {
		return false
	}
	existingJSON, err := json.Marshal(content(existing))
	if err != nil {
		return false
	}
	return bytes.Equal(desiredJSON, existingJSON)
}
