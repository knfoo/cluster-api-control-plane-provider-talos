// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

// CanUpdateMachineSet, the MachineDeployment hook that plans the in-place update of a
// MachineSet, i.e. of the worker Machines of a MachineDeployment.
//
// The MachineDeployment controller calls CanUpdateMachineSet before rolling out a MachineSet,
// applies the returned patches to the current objects of the request and then compares current
// and desired. Only the spec of the objects is compared and the bootstrap config reference of
// the MachineSet spec is cleaned up before the diff, so the hook patches the
// TalosConfigTemplate's spec.template.spec and the Kubernetes version of the MachineSet
// template. Everything else - an infrastructure machine template, a Talos version, a machine
// configuration change Talos can only apply with a reboot - gets no patch, which leaves
// current and desired different and makes Cluster API roll the MachineSet out.
//
// The request carries no Machine objects, so the machine configuration of the rollout is rendered
// for the live Machines of the machine set, which are read from the management cluster through the
// MachineSetNameLabel the MachineSet controller puts on every Machine it creates. Each Machine is
// rendered with its own infrastructure reference and therefore its own metadata secret, the way
// UpdateMachine renders a Machine, and every Machine of the set is DryRun with its own rendered
// configuration: the change is handled in place only when every Machine of the set accepts it with
// mode ApplyConfigurationRequest_NO_REBOOT. A MachineSet without Machines has no node to render or
// DryRun against and is planned from its template.
package inplaceupdate

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

// CanUpdateMachineSet is the CanUpdateMachineSet hook. It shares the pipeline of the
// CanUpdateMachine hook, planInPlaceUpdate: decode the machine configuration spec of the
// current and the desired TalosConfigTemplate, render the machine configuration, diff it and
// check the reboot guard; only the DryRun against a node of the machine set is specific to a
// MachineSet rollout.
func (h *Handler) CanUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) {
	resp.Status = runtimehooksv1.ResponseStatusSuccess

	if err := h.canUpdateMachineSet(ctx, req, resp); err != nil {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()
	}
}

// canUpdateMachineSet plans the in-place update of a MachineSet. A refusal is Success with no
// patch: current and desired stay different, so Cluster API rolls the MachineSet out. Only a
// failure of the hook itself is returned as an error.
func (h *Handler) canUpdateMachineSet(ctx context.Context, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse) error {
	machineSet := req.Current.MachineSet.Name

	refuse := func(reason string) error {
		h.log.Info("machine set cannot be updated in place", "machineSet", machineSet, "reason", reason)

		return nil
	}

	current := req.Current.MachineSet.Spec.Template.Spec
	desired := req.Desired.MachineSet.Spec.Template.Spec

	if current.InfrastructureRef != desired.InfrastructureRef {
		return refuse("the infrastructure machine template of the machine set changes")
	}

	// The hook never patches an infrastructure machine template, so every change of one is a
	// rollout.
	if !equalJSON(infraSpec(req.Current.InfrastructureMachineTemplate), infraSpec(req.Desired.InfrastructureMachineTemplate)) {
		return refuse("the infrastructure machine template spec changes")
	}

	if !current.Bootstrap.ConfigRef.IsDefined() || !desired.Bootstrap.ConfigRef.IsDefined() {
		return refuse("the machine set has no bootstrap configuration template")
	}

	// A machine set bootstrap configuration that is not a TalosConfigTemplate, or is bootstrap
	// data instead of a template, is not an error: it is just a change this hook cannot patch, so
	// the hook answers Success with no patch and Cluster API rolls the MachineSet out.
	if configKind(req.Current.BootstrapConfigTemplate) != "TalosConfigTemplate" || configKind(req.Desired.BootstrapConfigTemplate) != "TalosConfigTemplate" {
		return refuse("the bootstrap configuration template of the machine set is not a TalosConfigTemplate")
	}

	// A Kubernetes version change is handled in place only when it is the next minor version, the
	// way talosctl upgrade-k8s upgrades a node.
	if current.Version != desired.Version && !kubernetesVersionUpgrade(current.Version, desired.Version) {
		return refuse("the Kubernetes version changes")
	}

	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()

	// The machine configuration of a MachineSet rollout is the configuration the template renders
	// for the Machines of the machine set. A configuration the hooks cannot render is answered with
	// Success and no patch, which leaves the MachineSet different from its desired state and makes
	// Cluster API roll it out.
	machines, err := h.machineSetMachines(ctx, req)
	if err != nil {
		return refuse(err.Error())
	}

	if len(machines) == 0 {
		// There is no Machine to render the machine configuration for, so the template describes it
		// and there is no node to ask.
		plan, err := h.planInPlaceUpdate(ctx, req.Current.BootstrapConfigTemplate, req.Desired.BootstrapConfigTemplate, templateMachine(req.Current.MachineSet), templateMachine(req.Desired.MachineSet))
		if err != nil {
			return err
		}

		if plan.reason != "" {
			return refuse(plan.reason)
		}

		return patchMachineSet(h, req, resp, len(plan.ops), plan.versionChange)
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

		if len(plan.ops) == 0 {
			versionChange = plan.versionChange

			continue
		}

		// The reboot path guard of planInPlaceUpdate is the cheap half; this DryRun against the node
		// of the Machine its configuration was rendered for is the authoritative one, and it is what
		// decides a change Talos only applies after a reboot, such as machine/env on Talos v1.12. A
		// Machine whose node cannot be reached, or which does not answer, has not approved the
		// machine configuration, so no Machine of the set is updated in place.
		endpoint, applier, err := h.node(ctx, machine)
		if err != nil {
			return refuse(fmt.Sprintf("machine %q of the machine set %q cannot be reached for the DryRun of its machine configuration: %v", machine.Name, machineSet, err))
		}

		reason, err := h.dryRunReason(ctx, applier, endpoint, plan.config)
		if err != nil {
			return refuse(fmt.Sprintf("machine %q of the machine set does not answer the DryRun of its machine configuration: %v", machine.Name, err))
		}

		if reason != "" {
			return refuse(reason)
		}

		operations += len(plan.ops)
		versionChange = plan.versionChange
	}

	return patchMachineSet(h, req, resp, operations, versionChange)
}

// machineSetMachines reads the live Machines of the machine set. It returns no Machines and no
// error when the extension has no reader for them, exactly like the other capabilities of the
// metadata reader: the machine configuration is then planned from the template, as there is no node
// to render it for.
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

	if len(machines) == 0 {
		h.log.Info("the machine set has no machines, so its machine configuration is rendered from the template", "machineSet", machineSet)
	}

	return machines, nil
}

// patchMachineSet patches the two objects a MachineSet rollout can be patched into its desired
// state: the TalosConfigTemplate carrying the machine configuration and the Kubernetes version of
// the MachineSet template. Talos answers a configuration it can only apply after a boot with a mode
// other than NO_REBOOT, and an older Talos release refuses an immediate-mode apply outright, for
// example machine/env on Talos v1.12: such a Machine is DryRun before it is patched, and a machine
// set with a Machine that never approved the configuration gets no patch at all.
func patchMachineSet(h *Handler, req *runtimehooksv1.CanUpdateMachineSetRequest, resp *runtimehooksv1.CanUpdateMachineSetResponse, operations int, versionChange bool) error {
	if operations > 0 {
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

	h.log.Info("machine set can be updated in place", "machineSet", req.Current.MachineSet.Name, "operations", operations, "version", req.Desired.MachineSet.Spec.Template.Spec.Version)

	return nil
}

// machineOfSet returns a live Machine of a machine set with the Kubernetes version the machine set
// template describes. The Machine keeps its own name and infrastructure reference, which is what
// resolves the metadata secret the infrastructure provider (Metal3/CAPM3) wrote for it, so every
// Machine of the set is rendered with its own metadata.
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
