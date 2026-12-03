// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"fmt"
	"strings"

	"github.com/pkg/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// provisioningOnlyFields lists, per infrastructure kind, the spec fields its provider reads only
// when it provisions a host. A change of them does not touch a provisioned host, so it is patched
// together with an in-place update.
var provisioningOnlyFields = map[schema.GroupKind][][]string{
	{Group: "infrastructure.cluster.x-k8s.io", Kind: "Metal3Machine"}:         {{"spec", "image"}},
	{Group: "infrastructure.cluster.x-k8s.io", Kind: "Metal3MachineTemplate"}: {{"spec", "template", "spec", "image"}},
}

// infrastructurePatch returns the JSON patch that turns the current infrastructure object of a
// request into the desired one, or why the change has to roll out. The patch is empty when the specs
// do not differ.
func infrastructurePatch(current, desired runtime.RawExtension) ([]byte, string, error) {
	currentObject, err := infrastructureObject(current)
	if err != nil {
		return nil, "", err
	}

	desiredObject, err := infrastructureObject(desired)
	if err != nil {
		return nil, "", err
	}

	if equalJSON(currentObject.Object["spec"], desiredObject.Object["spec"]) {
		return nil, "", nil
	}

	kind := currentObject.GroupVersionKind().GroupKind()
	if desiredObject.GroupVersionKind().GroupKind() != kind {
		return nil, "the kind of the infrastructure object changes", nil
	}

	fields, ok := provisioningOnlyFields[kind]
	if !ok {
		return nil, fmt.Sprintf("the %s spec changes", kind.Kind), nil
	}

	patched := map[string]any{"spec": runtime.DeepCopyJSONValue(currentObject.Object["spec"])}
	ops := []jsonPatchOp{}

	for _, field := range fields {
		currentValue, currentFound, _ := unstructured.NestedFieldNoCopy(currentObject.Object, field...)
		desiredValue, desiredFound, _ := unstructured.NestedFieldNoCopy(desiredObject.Object, field...)

		path := "/" + strings.Join(field, "/")

		switch {
		case desiredFound && !currentFound:
			ops = append(ops, jsonPatchOp{Op: "add", Path: path, Value: desiredValue})
		case desiredFound && !equalJSON(currentValue, desiredValue):
			ops = append(ops, jsonPatchOp{Op: "replace", Path: path, Value: desiredValue})
		case !desiredFound && currentFound:
			ops = append(ops, jsonPatchOp{Op: "remove", Path: path})
		default:
			continue
		}

		if desiredFound {
			if err := unstructured.SetNestedField(patched, runtime.DeepCopyJSONValue(desiredValue), field...); err != nil {
				return nil, "", errors.Wrapf(err, "patching %s of the %s", path, kind.Kind)
			}
		} else {
			unstructured.RemoveNestedField(patched, field...)
		}
	}

	if !equalJSON(patched["spec"], desiredObject.Object["spec"]) {
		return nil, fmt.Sprintf("the %s spec changes in a field its provider reads after provisioning", kind.Kind), nil
	}

	patch, err := jsonPatch(ops)
	if err != nil {
		return nil, "", err
	}

	return patch, "", nil
}
