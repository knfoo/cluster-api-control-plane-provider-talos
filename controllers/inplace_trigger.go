// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimecatalog "sigs.k8s.io/cluster-api/api/runtime/catalog"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimev1beta2 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	capicontrollerutil "sigs.k8s.io/cluster-api/util/controller"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// triggerInPlaceUpdate writes the desired Machine, InfraMachine and TalosConfig of a control plane
// Machine, marks all of them with the UpdateInProgressAnnotation and marks the UpdateMachine hook
// pending on the Machine, as the control plane contract asks of a provider that supports in-place
// updates.
//
// Nothing calls it while the InPlaceUpdates feature gate is off, which is the default.
func (r *TalosControlPlaneReconciler) triggerInPlaceUpdate(ctx context.Context, controlPlane *ControlPlane, machine *clusterv1.Machine, machineUpToDateResult UpToDateResult) error {
	if r.overrideTriggerInPlaceUpdate != nil {
		return r.overrideTriggerInPlaceUpdate(ctx, machine, machineUpToDateResult)
	}

	log := ctrl.LoggerFrom(ctx).WithValues("machine", machine.Name)
	log.Info("triggering in-place update", "machine", machine.Name)

	// A MergeFrom patch rather than server-side apply: the Machine controller removes the annotation
	// when the update is done, and an apply would race with it over the ownership of the annotation.
	if _, ok := machine.Annotations[clusterv1.UpdateInProgressAnnotation]; !ok {
		orig := machine.DeepCopy()
		if machine.Annotations == nil {
			machine.Annotations = map[string]string{}
		}
		machine.Annotations[clusterv1.UpdateInProgressAnnotation] = ""

		if err := r.Client.Patch(ctx, machine, client.MergeFrom(orig)); err != nil {
			return errors.Wrapf(err, "failed to trigger in-place update for Machine %s/%s by setting the %s annotation", machine.Namespace, machine.Name, clusterv1.UpdateInProgressAnnotation)
		}

		// Wait until the cache observed the annotation, so the next reconcile does not trigger a second
		// in-place update concurrently.
		r.deferUntilCacheUpToDate(controlPlane, capicontrollerutil.StructuredObject(clusterv1.GroupVersion, "Machine"), machine.ResourceVersion)
	}

	desiredMachine := machineUpToDateResult.DesiredMachine
	desiredInfraMachine := machineUpToDateResult.DesiredInfraMachine
	desiredTalosConfig := machineUpToDateResult.DesiredTalosConfig

	if desiredInfraMachine == nil {
		return errors.Errorf("failed to complete triggering in-place update for Machine %s/%s, could not compute desired InfraMachine", machine.Namespace, machine.Name)
	}
	if desiredTalosConfig == nil {
		return errors.Errorf("failed to complete triggering in-place update for Machine %s/%s, could not compute desired TalosConfig", machine.Namespace, machine.Name)
	}

	// The InfraMachine is written first: it is the write most likely to fail.
	if err := r.applyOwned(ctx, withUpdateInProgressAnnotation(desiredInfraMachine)); err != nil {
		return errors.Wrapf(err, "failed to complete triggering in-place update for Machine %s/%s", machine.Namespace, machine.Name)
	}

	if err := r.applyOwned(ctx, withUpdateInProgressAnnotation(desiredTalosConfig)); err != nil {
		return errors.Wrapf(err, "failed to complete triggering in-place update for Machine %s/%s", machine.Namespace, machine.Name)
	}

	if err := r.applyMachine(ctx, desiredMachine, machine); err != nil {
		return errors.Wrapf(err, "failed to complete triggering in-place update for Machine %s/%s", machine.Namespace, machine.Name)
	}

	// Once the pending hook is written the Machine controller starts the in-place update.
	if err := MarkAsPending(ctx, r.Client, desiredMachine, true, runtimehooksv1.UpdateMachine); err != nil {
		return errors.Wrapf(err, "failed to complete triggering in-place update for Machine %s/%s", machine.Namespace, machine.Name)
	}

	// MarkAsPending patched the Machine, so its resource version changed.
	r.deferUntilCacheUpToDate(controlPlane, capicontrollerutil.StructuredObject(clusterv1.GroupVersion, "Machine"), desiredMachine.ResourceVersion)

	log.Info("completed triggering in-place update", "machine", machine.Name)

	if r.recorder != nil {
		r.recorder.Event(machine, corev1.EventTypeNormal, "SuccessfulStartInPlaceUpdate", "Machine starting in-place update")
	}

	return nil
}

// deferUntilCacheUpToDate tells the controller not to reconcile the TalosControlPlane before the cache
// observed the object the in-place update just wrote. Both handles are nil when the reconciler was
// built without a manager, and then there is nothing to defer.
func (r *TalosControlPlaneReconciler) deferUntilCacheUpToDate(controlPlane *ControlPlane, writtenObject capicontrollerutil.GroupVersionKindType, resourceVersion string) {
	if r.controller == nil || controlPlane == nil || controlPlane.TCP == nil {
		return
	}

	r.controller.DeferNextReconcileUntilCacheUpToDate(controlPlane.TCP, writtenObject, resourceVersion)
}

// withUpdateInProgressAnnotation returns a copy of obj with the UpdateInProgressAnnotation set, keeping
// the annotations the object already carries.
func withUpdateInProgressAnnotation(obj client.Object) client.Object {
	copied, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		copied = obj
	}

	annotations := maps.Clone(copied.GetAnnotations())
	if annotations == nil {
		annotations = map[string]string{}
	}

	annotations[clusterv1.UpdateInProgressAnnotation] = ""
	copied.SetAnnotations(annotations)

	return copied
}

// applyOwned writes the spec and the update-in-progress annotation of an object with server-side apply
// under the field manager of the TalosControlPlane, forcing ownership of the fields it sets.
//
// The labels and the other annotations are owned by the metadata field manager,
// capi-taloscontrolplane-metadata, and are deliberately left out of this apply so the two managers never
// own the same fields. InfraMachines and TalosConfigs are created by this controller, so an apply that
// is not forced would conflict with the manager that created them and could not unset fields.
func (r *TalosControlPlaneReconciler) applyOwned(ctx context.Context, obj client.Object) error {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return errors.Wrapf(err, "failed to convert %s %s to unstructured", obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName())
	}

	gvk := obj.GetObjectKind().GroupVersionKind()
	if gvk.Empty() {
		gvks, _, err := r.Client.Scheme().ObjectKinds(obj)
		if err != nil {
			return errors.Wrapf(err, "failed to get the kind of %s", obj.GetName())
		}

		gvk = gvks[0]
	}

	modified := &unstructured.Unstructured{Object: map[string]any{
		"spec": content["spec"],
	}}

	modified.SetGroupVersionKind(gvk)
	modified.SetName(obj.GetName())
	modified.SetNamespace(obj.GetNamespace())
	modified.SetUID(obj.GetUID())
	modified.SetOwnerReferences(obj.GetOwnerReferences())

	// Only the update-in-progress annotation and the annotations recording the template the object was
	// cloned from are owned here; the labels and the rest belong to the metadata field manager.
	annotations := map[string]string{}
	for key, value := range obj.GetAnnotations() {
		if key == clusterv1.TemplateClonedFromNameAnnotation ||
			key == clusterv1.TemplateClonedFromGroupKindAnnotation ||
			key == clusterv1.UpdateInProgressAnnotation {
			annotations[key] = value
		}
	}

	if len(annotations) > 0 {
		modified.SetAnnotations(annotations)
	}

	if err := r.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(modified), client.ForceOwnership, client.FieldOwner(tcpManagerName)); err != nil {
		return errors.Wrapf(err, "failed to apply %s %s", gvk.Kind, obj.GetName())
	}

	return nil
}

// MarkAsPending adds the intent to call hooks to the PendingHooksAnnotation of an object and patches it.
func MarkAsPending(ctx context.Context, c client.Client, obj client.Object, updateResourceVersionOnObject bool, hooks ...runtimecatalog.Hook) error {
	hookNames := make([]string, 0, len(hooks))
	for _, hook := range hooks {
		hookNames = append(hookNames, runtimecatalog.HookName(hook))
	}

	orig := obj.DeepCopyObject().(client.Object)

	if changed := markObjectAsPending(obj, hooks...); !changed {
		return nil
	}

	// When the caller does not want the resource version of the object it passed to change, patch a
	// copy of it instead.
	if !updateResourceVersionOnObject {
		obj = obj.DeepCopyObject().(client.Object)
	}

	if err := c.Patch(ctx, obj, client.MergeFrom(orig)); err != nil {
		return errors.Wrapf(err, "failed to mark %q hook(s) as pending", strings.Join(hookNames, ","))
	}

	return nil
}

// markObjectAsPending reports whether the pending hooks annotation changed.
func markObjectAsPending(obj client.Object, hooks ...runtimecatalog.Hook) bool {
	hookNames := make([]string, 0, len(hooks))
	for _, hook := range hooks {
		hookNames = append(hookNames, runtimecatalog.HookName(hook))
	}

	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}

	newAnnotationValue := addToCommaSeparatedList(annotations[runtimev1beta2.PendingHooksAnnotation], hookNames...)

	if annotations[runtimev1beta2.PendingHooksAnnotation] == newAnnotationValue {
		return false
	}

	annotations[runtimev1beta2.PendingHooksAnnotation] = newAnnotationValue
	obj.SetAnnotations(annotations)

	return true
}

// isHookPending reports whether a hook is named in the PendingHooksAnnotation of the object.
func isHookPending(hook runtimecatalog.Hook, obj metav1.Object) bool {
	return slices.Contains(
		strings.Split(obj.GetAnnotations()[runtimev1beta2.PendingHooksAnnotation], ","),
		runtimecatalog.HookName(hook),
	)
}

func addToCommaSeparatedList(original string, elems ...string) string {
	if len(elems) == 0 {
		return original
	}

	if original == "" {
		return strings.Join(elems, ",")
	}

	return original + "," + strings.Join(elems, ",")
}
