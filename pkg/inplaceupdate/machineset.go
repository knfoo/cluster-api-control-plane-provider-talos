// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// CanUpdateMachineSet, the hook that plans the in-place update of the worker Machines of a
// MachineDeployment.
//
// Cluster API applies the returned patches to the current objects and compares current and desired
// specs. Only a TalosConfigTemplate spec, the MachineSet Kubernetes version and the provisioning-only
// fields of an infrastructure machine template can be patched: everything else, any other change of
// the infrastructure machine template, a Talos version or a change Talos applies only
// after a reboot, gets no patch, so Cluster API rolls the MachineSet out.
//
// The request carries no Machine objects, so the machine configuration is rendered for the live
// Machines of the set, each with its own metadata secret, and every one of them must accept the
// configuration with mode ApplyConfigurationRequest_NO_REBOOT. A handler without a reader of the
// Machines plans a MachineSet from its template.
package inplaceupdate

import (
	"context"
	"fmt"

	"github.com/pkg/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

// CanUpdateMachineSet shares planInPlaceUpdate with CanUpdateMachine; only the DryRun against a
// node of the machine set is specific to a MachineSet rollout.
func (h *Handler) CanUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) {
	resp.Status = runtimehooksv1.ResponseStatusSuccess

	if err := h.canUpdateMachineSet(ctx, req, resp); err != nil {
		h.log.Info("the CanUpdateMachineSet hook failed", "machineSet", req.Current.MachineSet.Name, "error", err.Error())
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()
	}
}

// canUpdateMachineSet plans the in-place update of a MachineSet. A refusal is Success with no patch,
// which makes Cluster API roll the MachineSet out and replace every Machine of it; a change the hook
// cannot decide yet is returned as an error, which Cluster API retries.
func (h *Handler) canUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) error {
	machineSet := req.Current.MachineSet.Name

	refuse := func(reason string) error {
		h.log.Info("machine set cannot be updated in place", "machineSet", machineSet, "reason", reason)

		return nil
	}

	current := req.Current.MachineSet.Spec.Template.Spec
	desired := req.Desired.MachineSet.Spec.Template.Spec

	// A rollout rotates the name of the infrastructure machine template; Cluster API compares the
	// template specs only.
	if current.InfrastructureRef.APIGroup != desired.InfrastructureRef.APIGroup || current.InfrastructureRef.Kind != desired.InfrastructureRef.Kind {
		return refuse("the infrastructure machine template of the machine set changes")
	}

	infrastructure, reason, err := infrastructurePatch(req.Current.InfrastructureMachineTemplate, req.Desired.InfrastructureMachineTemplate)
	if err != nil {
		return err
	}

	if reason != "" {
		return refuse(reason)
	}

	if !current.Bootstrap.ConfigRef.IsDefined() || !desired.Bootstrap.ConfigRef.IsDefined() {
		return refuse("the machine set has no bootstrap configuration template")
	}

	// A bootstrap template that is not a TalosConfigTemplate is not an error: the hook cannot patch
	// it, so Cluster API rolls the MachineSet out.
	if configKind(req.Current.BootstrapConfigTemplate) != "TalosConfigTemplate" || configKind(req.Desired.BootstrapConfigTemplate) != "TalosConfigTemplate" {
		return refuse("the bootstrap configuration template of the machine set is not a TalosConfigTemplate")
	}

	// A Kubernetes version change is handled in place for a newer patch of the same minor
	// version and for the next minor version.
	if current.Version != desired.Version && !inPlaceKubernetesVersionUpgrade(current.Version, desired.Version) {
		return refuse("the Kubernetes version changes")
	}

	ctx, cancel := h.requestContext(ctx)
	defer cancel()

	// The machine configuration of the rollout is the one the template renders for the Machines of
	// the set.
	machines, err := h.machineSetMachines(ctx, req)
	if err != nil {
		return err
	}

	if len(machines) == 0 {
		// Without a reader of the Machines the template describes the machine configuration, and
		// there is no node to ask.
		plan, err := h.planInPlaceUpdate(ctx, req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate, templateMachine(req.Current.MachineSet), templateMachine(req.Desired.MachineSet))
		if errors.Is(err, errMetadataPending) {
			// A template has no metadata secret, and without Machines there is no host to wipe.
			return refuse(err.Error())
		}

		if err != nil {
			return err
		}

		if plan.reason != "" {
			return refuse(plan.reason)
		}

		if plan.unchanged && len(infrastructure) == 0 {
			return refuse(unchangedConfigReason)
		}

		return patchMachineSet(h, req, resp, len(plan.ops), plan.versionChange, infrastructure)
	}

	operations, versionChange := 0, false

	for _, machine := range machines {
		plan, err := h.planInPlaceUpdate(
			ctx,
			req.Current.BootstrapConfigTemplate,
			req.Desired.BootstrapConfigTemplate,
			machineOfSet(req.Current.MachineSet, machine),
			machineOfSet(req.Desired.MachineSet, machine),
		)
		if err != nil {
			return err
		}

		if plan.reason != "" {
			return refuse(plan.reason)
		}

		if plan.unchanged && len(infrastructure) == 0 {
			return refuse(unchangedConfigReason)
		}

		if len(plan.ops) == 0 {
			versionChange = plan.versionChange

			continue
		}

		// The node DryRun is the authoritative reboot check: a Machine whose node cannot be reached
		// or does not answer has not approved the configuration yet, so the hook fails and is retried.
		endpoint, applier, err := h.node(ctx, machine)
		if err != nil {
			return errors.Wrapf(err, "machine %q of the machine set %q cannot be reached for the DryRun of its machine configuration", machine.Name, machineSet)
		}

		reason, err := h.dryRunReason(ctx, applier, endpoint, plan.config)
		if err != nil {
			return errors.Wrapf(err, "machine %q of the machine set %q does not answer the DryRun of its machine configuration", machine.Name, machineSet)
		}

		if reason != "" {
			return refuse(reason)
		}

		operations += len(plan.ops)
		versionChange = plan.versionChange
	}

	return patchMachineSet(h, req, resp, operations, versionChange, infrastructure)
}

// machineSetMachines reads the live Machines of the machine set. Without a reader for them the
// machine configuration is planned from the template, as there is no node to render it for.
func (h *Handler) machineSetMachines(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest) ([]clusterv1.Machine, error) {
	machineSet := req.Current.MachineSet.Name

	reader, ok := h.metadata.(MachineSetMachineReader)
	if !ok {
		h.log.Info("there is no reader for the machines of the machine set, so its machine configuration is rendered from the template", "machineSet", machineSet)

		return nil, nil
	}

	machines, err := reader.MachineSetMachines(ctx, req.Current.MachineSet.Namespace, machineSet)
	if err != nil {
		return nil, fmt.Errorf("the machines of the machine set %q cannot be read, so its machine configuration cannot be rendered: %v", machineSet, err)
	}

	// Cluster API asks only about a machine set with replicas, so a machine set without Machines is
	// a stale read, and a refusal would replace the Machines it does have.
	if len(machines) == 0 {
		return nil, fmt.Errorf("no machines of the machine set %q are found", machineSet)
	}

	// A Machine being deleted is not updated, and its metadata secret may be gone already.
	live := make([]clusterv1.Machine, 0, len(machines))

	for _, machine := range machines {
		if machine.DeletionTimestamp.IsZero() {
			live = append(live, machine)
		}
	}

	if len(live) == 0 {
		return nil, fmt.Errorf("every machine of the machine set %q is being deleted", machineSet)
	}

	return live, nil
}

// patchMachineSet patches the TalosConfigTemplate carrying the machine configuration and the
// Kubernetes version of the MachineSet template. A machine set with a Machine that never approved the
// configuration gets no patch at all.
func patchMachineSet(h *Handler, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse, operations int, versionChange bool, infrastructure []byte) error {
	// A spec change that renders the configuration the nodes already have is still patched:
	// without it Cluster API rolls the MachineSet out, which reprovisions its Machines.
	specChanged, err := configSpecChanged(req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate)
	if err != nil {
		return err
	}

	if operations > 0 || specChanged {
		patch, err := configPatch(req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate)
		if err != nil {
			return err
		}

		resp.BootstrapConfigTemplatePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     patch,
		}
	}

	if versionChange {
		patch, err := jsonPatch([]jsonPatchOp{{Op: "replace", Path: "/spec/template/spec/version", Value: req.Desired.MachineSet.Spec.Template.Spec.Version}})
		if err != nil {
			return err
		}

		resp.MachineSetPatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     patch,
		}
	}

	if len(infrastructure) > 0 {
		resp.InfrastructureMachineTemplatePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     infrastructure,
		}
	}

	h.log.Info("machine set can be updated in place", "machineSet", req.Current.MachineSet.Name, "operations", operations, "version", req.Desired.MachineSet.Spec.Template.Spec.Version)

	return nil
}

// machineOfSet returns a live Machine of a machine set with the Kubernetes version the machine set
// template describes, keeping its own name and infrastructure reference so it renders with its own
// metadata.
func machineOfSet(machineSet clusterv1.MachineSet, machine clusterv1.Machine) clusterv1.Machine {
	rendered := machine.DeepCopy()
	rendered.Spec.Version = machineSet.Spec.Template.Spec.Version

	return *rendered
}

// templateMachine builds the Machine a MachineSet template describes. It is only used for a
// MachineSet with no Machines: CanUpdateMachineSet carries no Machine objects, so the machine
// configuration of such a rollout is rendered from the template spec.
func templateMachine(machineSet clusterv1.MachineSet) clusterv1.Machine {
	return clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      machineSet.Name,
			Namespace: machineSet.Namespace,
		},
		Spec: machineSet.Spec.Template.Spec,
	}
}
