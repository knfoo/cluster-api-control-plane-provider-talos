// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// The CanUpdateMachineSet hook of the MachineDeployment controller, the in-place update of
// worker Machines, and the Talos address Cluster API copies from the infrastructure machine
// into the Machine status.
package inplaceupdate

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

// workerMachineSet builds the MachineSet of a MachineDeployment rollout. The MachineSet of
// a rollout always points at an infrastructure machine template and a bootstrap config
// template, as createRequest of the MachineDeployment controller reads them
// (machinedeployment_canupdatemachineset.go: getTemplateObjects).
func workerMachineSet(name, version, templateName string) clusterv1.MachineSet {
	replicas := int32(2)

	return clusterv1.MachineSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: clusterv1.MachineSetSpec{
			ClusterName: "test-cluster",
			Replicas:    &replicas,
			Selector:    metav1.LabelSelector{MatchLabels: map[string]string{"component": "worker"}},
			Template: clusterv1.MachineTemplateSpec{
				ObjectMeta: clusterv1.ObjectMeta{Labels: map[string]string{"component": "worker"}},
				Spec: clusterv1.MachineSpec{
					ClusterName:       "test-cluster",
					Version:           version,
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TalosInfraMachineTemplate", Name: "infra-template"},
					Bootstrap: clusterv1.Bootstrap{
						ConfigRef: clusterv1.ContractVersionedObjectReference{APIGroup: "bootstrap.cluster.x-k8s.io", Kind: "TalosConfigTemplate", Name: templateName},
					},
				},
			},
		},
	}
}

// talosConfigTemplateRaw builds a TalosConfigTemplate object as the Runtime SDK passes it:
// cleanupUnstructured of the MachineDeployment controller keeps apiVersion, kind, metadata
// and spec, and the machine configuration lives in spec.template.spec.
func talosConfigTemplateRaw(name string, spec map[string]any) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1alpha3",
		"kind":       "TalosConfigTemplate",
		"metadata":   map[string]any{"name": name},
		"spec":       map[string]any{"template": map[string]any{"spec": spec}},
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

func talosConfigTemplate(name, data string) runtime.RawExtension {
	return talosConfigTemplateRaw(name, map[string]any{
		"talosVersion": "v1.14.0",
		"data":         data,
	})
}

func infraMachineTemplate(name, image string) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "infrastructure.cluster.x-k8s.io/v1beta2",
		"kind":       "TalosInfraMachineTemplate",
		"metadata":   map[string]any{"name": name},
		"spec":       map[string]any{"template": map[string]any{"spec": map[string]any{"image": image}}},
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

func canUpdateMachineSetRequest(currentSet, desiredSet clusterv1.MachineSet, currentTemplate, desiredTemplate, infraTemplate runtime.RawExtension) *runtimehooksv1.CanUpdateMachineSetRequest {
	return &runtimehooksv1.CanUpdateMachineSetRequest{
		Current: runtimehooksv1.CanUpdateMachineSetRequestObjects{
			MachineSet:                    currentSet,
			InfrastructureMachineTemplate: infraTemplate,
			BootstrapConfigTemplate:       currentTemplate,
		},
		Desired: runtimehooksv1.CanUpdateMachineSetRequestObjects{
			MachineSet:                    desiredSet,
			InfrastructureMachineTemplate: infraTemplate,
			BootstrapConfigTemplate:       desiredTemplate,
		},
	}
}

func unmarshalPatch(patch []byte) []jsonPatchOp {
	ops := []jsonPatchOp{}

	if err := json.Unmarshal(patch, &ops); err != nil {
		panic(err)
	}

	return ops
}

// TestCanUpdateMachineSetInPlaceForTemplateChange checks the end-to-end case: a new
// TalosConfigTemplate whose machine configuration differs in a way Talos applies without a
// reboot is answered with the patch of spec.template.spec, so the MachineSet is not rolled
// out and the same Machines are kept.
func TestCanUpdateMachineSetInPlaceForTemplateChange(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	request := canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
		talosConfigTemplate("talosconfig-1", baseConfig),
		talosConfigTemplate("talosconfig-2", changedConfig),
		infraMachineTemplate("infra-template", "talos-image"),
	)

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigTemplatePatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty())

	ops := unmarshalPatch(resp.BootstrapConfigTemplatePatch.Patch)
	g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/template/spec/data", Value: changedConfig}))
	g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty())
	g.Expect(resp.InfrastructureMachineTemplatePatch.Patch).To(BeEmpty())
}

// TestCanUpdateMachineSetInPlaceForATemplateThatRendersTheSameConfiguration checks a new
// TalosConfigTemplate whose spec differs but renders the machine configuration the nodes already
// have: the template is patched, so Cluster API updates the MachineSet in place with nothing to
// apply instead of reprovisioning its Machines.
func TestCanUpdateMachineSetInPlaceForATemplateThatRendersTheSameConfiguration(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
		talosConfigTemplate("talosconfig-1", baseConfig),
		talosConfigTemplate("talosconfig-2", baseConfig+"# a comment\n"),
		infraMachineTemplate("infra-template", "talos-image"),
	), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty())
	g.Expect(unmarshalPatch(resp.BootstrapConfigTemplatePatch.Patch)).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/template/spec/data", Value: baseConfig + "# a comment\n"}))
	g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty())
}

// TestCanUpdateMachineSetInPlaceForKubernetesVersion checks that a Kubernetes version change
// of the MachineSet template is patched on the MachineSet itself: the bootstrap template is
// unchanged, so only spec.template.spec.version is patched.
func TestCanUpdateMachineSetInPlaceForKubernetesVersion(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	request := canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.34.0", "talosconfig-2"),
		talosConfigTemplate("talosconfig-1", baseConfig),
		talosConfigTemplate("talosconfig-2", baseConfig),
		infraMachineTemplate("infra-template", "talos-image"),
	)

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.MachineSetPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))

	ops := unmarshalPatch(resp.MachineSetPatch.Patch)
	g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/template/spec/version", Value: "v1.34.0"}))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())
}

// TestCanUpdateMachineSetInPlaceForKubernetesPatchVersion checks that a newer patch release of the
// Kubernetes version of a MachineSet template is patched on the MachineSet, as the next minor version
// is, while a patch downgrade, a jump of more than one minor version and a major version are not.
func TestCanUpdateMachineSetInPlaceForKubernetesPatchVersion(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name           string
		version        string
		desiredVersion string
		accepts        bool
	}{
		{name: "a newer patch of the same minor version", version: "v1.37.2", desiredVersion: "v1.37.3", accepts: true},
		{name: "the next minor version with a patch", version: "v1.36.6", desiredVersion: "v1.37.2", accepts: true},
		{name: "a patch downgrade", version: "v1.37.3", desiredVersion: "v1.37.2", accepts: false},
		{name: "a jump of two minor versions", version: "v1.35.1", desiredVersion: "v1.37.0", accepts: false},
		{name: "a major version", version: "v1.37.2", desiredVersion: "v2.0.0", accepts: false},
	} {
		applier := newFakeApplier()
		handler := fakeHandler(applier, clusterMetadata())

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", test.version, "talosconfig-1"),
			workerMachineSet("workers", test.desiredVersion, "talosconfig-1"),
			talosConfigTemplate("talosconfig-1", baseConfig),
			talosConfigTemplate("talosconfig-1", baseConfig),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.name)

		if !test.accepts {
			g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), "%s: the machine set is rolled out", test.name)
			g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())

			continue
		}

		g.Expect(resp.MachineSetPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
		g.Expect(unmarshalPatch(resp.MachineSetPatch.Patch)).To(ContainElement(jsonPatchOp{
			Op:    "replace",
			Path:  "/spec/template/spec/version",
			Value: test.desiredVersion,
		}))
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())
	}
}

// TestCanUpdateMachineSetInPlaceForTemplateAndKubernetesVersion checks both patches together,
// the combination the e2e scenario inplace_workers drives.
func TestCanUpdateMachineSetInPlaceForTemplateAndKubernetesVersion(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	request := canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.34.0", "talosconfig-2"),
		talosConfigTemplate("talosconfig-1", baseConfig),
		talosConfigTemplate("talosconfig-2", changedConfig),
		infraMachineTemplate("infra-template", "talos-image"),
	)

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty())
	g.Expect(resp.MachineSetPatch.Patch).NotTo(BeEmpty())
}

// TestCanUpdateMachineSetRendersAGeneratedTemplate checks that the machine configuration of a
// TalosConfigTemplate created with generateType is rendered the way the bootstrap provider
// renders it, so a strategic patch that only changes machine configuration is handled in
// place.
func TestCanUpdateMachineSetRendersAGeneratedTemplate(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	current := talosConfigTemplateRaw("talosconfig-1", map[string]any{
		"talosVersion":     "v1.14.0",
		"generateType":     "worker",
		"strategicPatches": []string{"machine:\n  files:\n    - path: /var/inplace/keepalive\n      content: \"600\"\n"},
	})
	desired := talosConfigTemplateRaw("talosconfig-2", map[string]any{
		"talosVersion":     "v1.14.0",
		"generateType":     "worker",
		"strategicPatches": []string{"machine:\n  files:\n    - path: /var/inplace/keepalive\n      content: \"900\"\n"},
	})

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
		current,
		desired,
		infraMachineTemplate("infra-template", "talos-image"),
	), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty())
	g.Expect(unmarshalPatch(resp.BootstrapConfigTemplatePatch.Patch)).To(ContainElement(jsonPatchOp{
		Op:    "replace",
		Path:  "/spec/template/spec/strategicPatches",
		Value: []any{"machine:\n  files:\n    - path: /var/inplace/keepalive\n      content: \"900\"\n"},
	}))
}

// TestCanUpdateMachineSetInPlaceForATalosInstallerUpgrade checks that a MachineSet whose machine
// configuration changes only the installer, and whose nodes run a Talos image that installer updates
// in place, is patched. Every node of the set DryRuns the configuration without the installer it is
// about to install.
func TestCanUpdateMachineSetInPlaceForATalosInstallerUpgrade(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		current string
		desired string
		keeps   string
		reason  string
	}{
		{current: installerConfig("aaaaaaaa", "v1.14.4"), desired: installerConfig("aaaaaaaa", "v1.14.5"), keeps: "factory.talos.dev/installer/aaaaaaaa:v1.14.4", reason: "the installer of the next patch of the same Talos minor version"},
		{current: installerConfig("aaaaaaaa", "v1.14.4"), desired: installerConfig("bbbbbbbb", "v1.14.4"), keeps: "factory.talos.dev/installer/aaaaaaaa:v1.14.4", reason: "the Image Factory schematic of the Talos version the nodes run"},
	} {
		applier := newFakeApplier()
		applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}

		nodes := &machineSetNodes{
			fakeMetadata: clusterMetadata(),
			machines: []machineSetNode{
				{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
				{name: "worker-2", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.6"}}},
			},
		}

		handler := fakeHandler(applier, nodes)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			talosConfigTemplate("talosconfig-1", test.current),
			talosConfigTemplate("talosconfig-2", test.desired),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.reason)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty(), "the installer the machine configuration names is patched in place: %s", test.reason)
		g.Expect(applier.dryRunRuns).To(Equal(2), "every node of the set answers the DryRun of its machine configuration")

		for _, config := range applier.dryRunConfigs {
			g.Expect(config).To(ContainSubstring(test.keeps), "the DryRun of a node keeps the installer the node runs: %s", test.reason)
		}
	}
}

// TestCanUpdateMachineSetNoPatchForRolloutChanges checks the changes the extension never
// patches: a machine configuration Talos can only apply with a reboot, a Talos version
// change, an infrastructure machine template change, a Kubernetes version jump of more than
// one minor version, and a template that does not change at all. Every one of them leaves
// the MachineSet different from its desired state, which makes Cluster API roll it out.
func TestCanUpdateMachineSetNoPatchForRolloutChanges(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name            string
		currentTemplate runtime.RawExtension
		desiredTemplate runtime.RawExtension
		infraTemplate   runtime.RawExtension
		version         string
		desiredVersion  string
		// reboot makes the node answer the DryRun with a reboot requirement.
		reboot bool
		// noSchematic is a node that was not booted from an Image Factory image.
		noSchematic bool
	}{
		{name: "a reboot required machine configuration change", reboot: true, currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplate("talosconfig-2", rebootConfig), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "a Talos installer of the next minor version", currentTemplate: talosConfigTemplate("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")), desiredTemplate: talosConfigTemplate("talosconfig-2", installerConfig("aaaaaaaa", "v1.15.0")), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "a Talos installer older than the one the set runs", currentTemplate: talosConfigTemplate("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")), desiredTemplate: talosConfigTemplate("talosconfig-2", installerConfig("aaaaaaaa", "v1.14.3")), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "an Image Factory installer for a node that has no schematic", noSchematic: true, currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplate("talosconfig-2", installDiskConfig), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "a Talos version change", currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplateRaw("talosconfig-2", map[string]any{"talosVersion": "v1.15.0", "data": baseConfig}), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "an infrastructure machine template change", currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplate("talosconfig-2", baseConfig), infraTemplate: infraMachineTemplate("infra-template", "talos-image-2"), version: "v1.33.1", desiredVersion: "v1.33.1"},
		{name: "a Kubernetes version jump of two minor versions", currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplate("talosconfig-2", baseConfig), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.35.0"},
		{name: "no change at all", currentTemplate: talosConfigTemplate("talosconfig-1", baseConfig), desiredTemplate: talosConfigTemplate("talosconfig-2", baseConfig), infraTemplate: infraMachineTemplate("infra-template", "talos-image"), version: "v1.33.1", desiredVersion: "v1.33.1"},
	} {
		applier := newFakeApplier()
		applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
		applier.alwaysReboot = test.reboot

		if test.noSchematic {
			applier.image.Schematic = ""
		}

		handler := fakeHandler(applier, &machineSetNodes{
			fakeMetadata: clusterMetadata(),
			machines: []machineSetNode{
				{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
			},
		})

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", test.version, "talosconfig-1"),
			workerMachineSet("workers", test.desiredVersion, "talosconfig-2"),
			test.currentTemplate,
			test.desiredTemplate,
			test.infraTemplate,
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), "%s: %s", test.name, resp.Message)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), "%s: the bootstrap config template must not be patched", test.name)
		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), "%s: the machine set must not be patched", test.name)
		g.Expect(resp.InfrastructureMachineTemplatePatch.Patch).To(BeEmpty(), "%s: the infrastructure machine template is never patched", test.name)
	}
}

// TestCanUpdateMachineSetNoPatchWithoutATalosConfigTemplate checks the MachineSets the extension cannot patch
// because their bootstrap configuration is not a TalosConfigTemplate. Bootstrap data and a template of another
// bootstrap provider are not errors: the hook answers Success with no patch, which
// leaves the MachineSet different from its desired state and makes Cluster API roll it out.
func TestCanUpdateMachineSetNoPatchWithoutATalosConfigTemplate(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name            string
		currentSet      clusterv1.MachineSet
		desiredSet      clusterv1.MachineSet
		currentTemplate runtime.RawExtension
		desiredTemplate runtime.RawExtension
	}{
		{
			name:            "bootstrap data instead of a bootstrap config template",
			currentSet:      machineSetWithBootstrapData("workers", "v1.33.1", "talosconfig-data-1"),
			desiredSet:      machineSetWithBootstrapData("workers", "v1.33.1", "talosconfig-data-2"),
			currentTemplate: runtime.RawExtension{},
			desiredTemplate: runtime.RawExtension{},
		},
		{
			name:            "a bootstrap config template of another provider",
			currentSet:      workerMachineSet("workers", "v1.33.1", "cloudinit-1"),
			desiredSet:      workerMachineSet("workers", "v1.33.1", "cloudinit-2"),
			currentTemplate: rawConfigTemplate("cloudinit-1", "CloudInitConfigTemplate"),
			desiredTemplate: rawConfigTemplate("cloudinit-2", "CloudInitConfigTemplate"),
		},
	} {
		applier := newFakeApplier()
		handler := fakeHandler(applier, clusterMetadata())

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			test.currentSet,
			test.desiredSet,
			test.currentTemplate,
			test.desiredTemplate,
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.name)
		g.Expect(resp.Message).To(BeEmpty(), "%s: a machine set the extension cannot patch is not a failure", test.name)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)
	}
}

// machineSetWithBootstrapData builds a MachineSet whose machines carry bootstrap data rather than a reference
// to a bootstrap config template.
func machineSetWithBootstrapData(name, version, secretName string) clusterv1.MachineSet {
	machineSet := workerMachineSet(name, version, "")
	machineSet.Spec.Template.Spec.Bootstrap.ConfigRef = clusterv1.ContractVersionedObjectReference{}
	machineSet.Spec.Template.Spec.Bootstrap.DataSecretName = &secretName

	return machineSet
}

// rawConfigTemplate builds a bootstrap config template object of any provider.
func rawConfigTemplate(name, kind string) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1beta2",
		"kind":       kind,
		"metadata":   map[string]any{"name": name},
		"spec":       map[string]any{"template": map[string]any{"spec": map[string]any{}}},
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

// TestCanUpdateMachineWorkerMachineConfigChange checks that a worker Machine of a
// MachineSet whose node reports only a kubelet is handled by the machine configuration patch
// and the DryRun of the node.
func TestCanUpdateMachineWorkerMachineConfigChange(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.node = NodeStatus{Kubelet: "ghcr.io/siderolabs/kubelet:v1.33.1-fat"}
	handler := fakeHandler(applier, clusterMetadata())

	current := machine("worker-1", "v1.33.1")
	current.Spec.ProviderID = "talos://10.0.0.2"

	desired := machine("worker-1", "v1.33.1")
	desired.Spec.ProviderID = "talos://10.0.0.2"

	request := &runtimehooksv1.CanUpdateMachineRequest{
		Current: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               current,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", baseConfig),
		},
		Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               desired,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
	g.Expect(applier.endpoints).To(ContainElement("10.0.0.2"))
}

// TestCanUpdateMachineForATalosConfigThatRendersTheSameConfiguration checks that a TalosConfig
// whose spec differs but renders the machine configuration the node already has is patched, so
// Cluster API updates the Machine in place with nothing to apply instead of reprovisioning it.
func TestCanUpdateMachineForATalosConfigThatRendersTheSameConfiguration(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	current := machine("worker-1", "v1.33.1")
	current.Spec.ProviderID = "talos://10.0.0.2"

	desired := machine("worker-1", "v1.33.1")
	desired.Spec.ProviderID = "talos://10.0.0.2"

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), &runtimehooksv1.CanUpdateMachineRequest{
		Current: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               current,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", baseConfig),
		},
		Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               desired,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", baseConfig+"# a comment\n"),
		},
	}, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(unmarshalPatch(resp.BootstrapConfigPatch.Patch)).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/data", Value: baseConfig + "# a comment\n"}))
}

// TestUpdateMachineWorkerKubernetesVersionUpgradesKubeletOnly checks that the Kubernetes
// version of a worker Machine is changed in place and that the configuration applied to the
// node patches the kubelet only: the components of a control plane are not touched, as
// talosctl upgrade-k8s does for a node without control-plane components.
func TestUpdateMachineWorkerKubernetesVersionUpgradesKubeletOnly(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.node = NodeStatus{Kubelet: "ghcr.io/siderolabs/kubelet:v1.33.1-fat"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("worker-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", baseConfig),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.applyRuns).To(Equal(1))

	applied := applier.applied["10.0.0.2"]
	g.Expect(applied).To(ContainSubstring("kubelet:v1.34.0"))
	g.Expect(applied).NotTo(ContainSubstring("kube-apiserver"), "a worker Machine has no kube-apiserver to upgrade")
	g.Expect(applier.node.Kubelet).To(Equal("ghcr.io/siderolabs/kubelet:v1.34.0-fat"))
	g.Expect(componentsAtTarget(applier.node, "v1.34.0")).To(BeTrue())

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(applier.applyRuns).To(Equal(1))
}

// TestUpdateMachineUsesTheAddressOfTheMachine checks that the Talos API endpoint is the
// address the infrastructure provider reported for the machine, which Cluster API copies into
// the Machine status (clusterv1.MachineStatus.Addresses: "This field is copied from the
// infrastructure provider reference"), before the ExtensionConfig settings and the ProviderID.
func TestUpdateMachineUsesTheAddressOfTheMachine(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.node = NodeStatus{Kubelet: "ghcr.io/siderolabs/kubelet:v1.33.1-fat"}

	metadata := &fakeMetadataWithAddresses{fakeMetadata: clusterMetadata(), addresses: []clusterv1.MachineAddress{
		{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
		{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
	}}

	handler := fakeHandler(applier, metadata)

	worker := machine("worker-1", "v1.33.1")
	worker.Spec.ProviderID = "talos://10.0.0.2"

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               worker,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.endpoints).NotTo(BeEmpty())

	for _, endpoint := range applier.endpoints {
		g.Expect(endpoint).To(Equal("10.0.0.5"), "the node was addressed at %q instead of the address of the Machine", endpoint)
	}
}

// fakeMetadataWithAddresses is the fake management cluster of render_test.go plus the
// Machine status addresses the hooks read to reach a node.
type fakeMetadataWithAddresses struct {
	*fakeMetadata

	addresses []clusterv1.MachineAddress
	err       error
}

func (f *fakeMetadataWithAddresses) MachineAddresses(_ context.Context, _, _ string) ([]clusterv1.MachineAddress, error) {
	if f.err != nil {
		return nil, f.err
	}

	return f.addresses, nil
}

// TestUpdateMachineFailsWhenTheMachineHasNoAddress checks that a Machine status without
// addresses is not replaced by an ExtensionConfig setting or a ProviderID fallback.
func TestUpdateMachineFailsWhenTheMachineHasNoAddress(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, &fakeMetadataWithAddresses{fakeMetadata: clusterMetadata()})

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("worker-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("has no address in its status"))
	g.Expect(applier.endpoints).To(BeEmpty())
	g.Expect(applier.applyRuns).To(BeZero())
}

// machineEnvConfig is the machine configuration of the reboot-required step of the in-place
// e2e test: a variable under machine/env.
const machineEnvConfig = `version: v1alpha1
machine:
  env:
    E2E_REBOOT_REQUIRED: "1"
  network:
    hostname: worker-1
  files:
    - path: /var/inplace/first
      content: original
cluster:
  token: bootstrap-token
`

// machineSetNodes is the fake management cluster of render_test.go plus the Machines of a
// machine set and the addresses their infrastructure providers reported, which is what
// CanUpdateMachineSet needs to DryRun the machine configuration of a rollout against a node.
type machineSetNodes struct {
	*fakeMetadata

	machines []machineSetNode
	err      error
}

type machineSetNode struct {
	name     string
	deleting bool
	// infrastructureRef is the name of the infrastructure machine of the Machine, which is what
	// metadataFrom.infrastructureMachine derives its metadata secret name from.
	infrastructureRef string
	addresses         []clusterv1.MachineAddress
}

func (f *machineSetNodes) MachineSetMachines(_ context.Context, _, _ string) ([]clusterv1.Machine, error) {
	if f.err != nil {
		return nil, f.err
	}

	machines := make([]clusterv1.Machine, 0, len(f.machines))

	for _, node := range f.machines {
		machines = append(machines, nodeMachine(node))
	}

	return machines, nil
}

// nodeMachine builds the Machine a machine set node stands for, with the infrastructure reference
// its infrastructure provider gave it: metadataFrom.infrastructureMachine derives the name of its
// metadata secret from that reference.
func nodeMachine(node machineSetNode) clusterv1.Machine {
	machine := clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: node.name, Namespace: "default"},
		Spec: clusterv1.MachineSpec{
			ClusterName:       "test-cluster",
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TalosInfraMachine", Name: node.infrastructureRef},
		},
	}

	if node.deleting {
		machine.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
	}

	return machine
}

func (f *machineSetNodes) MachineAddresses(_ context.Context, _, name string) ([]clusterv1.MachineAddress, error) {
	for _, node := range f.machines {
		if node.name == name {
			return node.addresses, nil
		}
	}

	return nil, nil
}

// TestCanUpdateMachineSetDryRunsTheMachineConfigurationAgainstItsNodes checks that the hook
// asks a live Machine of the machine set whether the rendered desired configuration is accepted
// with mode ApplyConfigurationRequest_NO_REBOOT, and a node that needs a reboot or that refuses
// configuration in immediate mode - machine/env on Talos v1.12, "this config change can't be
// applied in immediate mode" - gets no patch, so Cluster API rolls the MachineSet out instead
// of starting an in-place update the node can never finish. The Talos version of the template
// is not consulted: the node is the authority.
func TestCanUpdateMachineSetDryRunsTheMachineConfigurationAgainstItsNodes(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name      string
		immediate bool
		reboot    bool
		wantPatch bool
	}{
		{name: "the node applies machine/env with mode NO_REBOOT", wantPatch: true},
		{name: "the node needs a reboot for machine/env", reboot: true, wantPatch: false},
		{name: "the node refuses machine/env in immediate mode", immediate: true, wantPatch: false},
	} {
		applier := newFakeApplier()
		applier.immediateRefusal = test.immediate
		applier.alwaysReboot = test.reboot

		nodes := &machineSetNodes{
			fakeMetadata: clusterMetadata(),
			machines: []machineSetNode{
				{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
			},
		}

		handler := fakeHandler(applier, nodes)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			talosConfigTemplateRaw("talosconfig-1", map[string]any{"talosVersion": "v1.12.12", "data": baseConfig}),
			talosConfigTemplateRaw("talosconfig-2", map[string]any{"talosVersion": "v1.12.12", "data": machineEnvConfig}),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.name)

		if test.wantPatch {
			g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty(), test.name)
		} else {
			g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), test.name)
		}

		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.InfrastructureMachineTemplatePatch.Patch).To(BeEmpty(), test.name)
		g.Expect(applier.dryRunRuns).To(Equal(1), test.name)
		g.Expect(applier.endpoints).To(ContainElement("10.0.0.5"), test.name)
	}
}

// TestCanUpdateMachineSetPatchesWithoutALiveMachine checks the case in which no node can be
// asked and the hook still patches the template: an extension started without --kubeconfig has
// no reader for the Machines of the machine set, exactly like the other optional capabilities of
// the metadata reader.
func TestCanUpdateMachineSetPatchesWithoutALiveMachine(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name     string
		metadata MetadataReader
	}{
		{name: "the extension has no reader for the machines of the machine set", metadata: clusterMetadata()},
	} {
		applier := newFakeApplier()
		handler := fakeHandler(applier, test.metadata)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			talosConfigTemplateRaw("talosconfig-1", map[string]any{"talosVersion": "v1.12.12", "data": baseConfig}),
			talosConfigTemplateRaw("talosconfig-2", map[string]any{"talosVersion": "v1.12.12", "data": machineEnvConfig}),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.name)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty(), test.name)
		g.Expect(applier.dryRunRuns).To(BeZero(), test.name)
	}
}

// TestCanUpdateMachineSetFailsWhenNoNodeIsDryRun checks that an in-place update nobody DryRunned is not
// approved: when the Machines of the machine set cannot be read, are not found, or cannot be reached, no node
// was asked whether it accepts the machine configuration with mode ApplyConfigurationRequest_NO_REBOOT. The
// hook fails and Cluster API retries; a refusal would replace every Machine of the set.
func TestCanUpdateMachineSetFailsWhenNoNodeIsDryRun(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name     string
		metadata *machineSetNodes
	}{
		{
			name:     "the machines of the machine set cannot be read",
			metadata: &machineSetNodes{fakeMetadata: clusterMetadata(), err: errors.New("the management cluster did not answer")},
		},
		{
			name:     "no machines of the machine set are found",
			metadata: &machineSetNodes{fakeMetadata: clusterMetadata()},
		},
		{
			name: "every machine of the machine set is being deleted",
			metadata: &machineSetNodes{
				fakeMetadata: clusterMetadata(),
				machines:     []machineSetNode{{name: "worker-1", deleting: true, addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}}},
			},
		},
		{
			name: "no machine of the machine set has an address",
			metadata: &machineSetNodes{
				fakeMetadata: clusterMetadata(),
				machines: []machineSetNode{
					{name: "worker-1"},
					{name: "worker-2"},
				},
			},
		},
	} {
		applier := newFakeApplier()
		handler := fakeHandler(applier, test.metadata)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			talosConfigTemplateRaw("talosconfig-1", map[string]any{"talosVersion": "v1.12.12", "data": baseConfig}),
			talosConfigTemplateRaw("talosconfig-2", map[string]any{"talosVersion": "v1.12.12", "data": machineEnvConfig}),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure), test.name)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)
		g.Expect(applier.dryRunRuns).To(BeZero(), test.name)
	}
}

// silentApplier stands in for a node that never answers the Talos API: every call returns only when
// its context is done, which is what a node that does not respond does inside a hook request.
type silentApplier struct{}

func (silentApplier) DryRun(ctx context.Context, _ string, _ []byte) (ApplyStatus, error) {
	<-ctx.Done()

	return ApplyStatus{}, errors.New("the node did not answer")
}

func (silentApplier) Apply(ctx context.Context, _ string, _ []byte) error {
	<-ctx.Done()

	return errors.New("the node did not answer")
}

func (silentApplier) NodeStatus(ctx context.Context, _ string) (NodeStatus, error) {
	<-ctx.Done()

	return NodeStatus{}, errors.New("the node did not answer")
}

func (silentApplier) TalosImage(ctx context.Context, _ string) (TalosImage, error) {
	<-ctx.Done()

	return TalosImage{}, errors.New("the node did not answer")
}

func (silentApplier) MachineState(ctx context.Context, _ string) (MachineState, error) {
	<-ctx.Done()

	return MachineState{}, errors.New("the node did not answer")
}

func (silentApplier) Upgrade(ctx context.Context, _ string, _ string) error {
	<-ctx.Done()

	return errors.New("the node did not answer")
}

func (silentApplier) Reboot(ctx context.Context, _ string) error {
	<-ctx.Done()

	return errors.New("the node did not answer")
}

func (silentApplier) EtcdHealthy(ctx context.Context, _ string) error {
	<-ctx.Done()

	return errors.New("the node did not answer")
}

func (silentApplier) BootstrapManifests(ctx context.Context, _ string) ([]*unstructured.Unstructured, error) {
	<-ctx.Done()

	return nil, errors.New("the node did not answer")
}

// TestCanUpdateMachineSetFailsForAnUnreachableNodeInsideTheHookTimeout checks that the work of one
// hook request is bounded by the timeout Cluster API calls the hook with: the runtime client puts the
// timeout of the handler registration in the deadline of the request context, and the Talos calls of
// the request end inside that deadline. A node that never answers then fails the hook inside the
// deadline, and Cluster API retries.
func TestCanUpdateMachineSetFailsForAnUnreachableNodeInsideTheHookTimeout(t *testing.T) {
	g := NewWithT(t)

	nodes := &machineSetNodes{
		fakeMetadata: clusterMetadata(),
		machines: []machineSetNode{
			{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
		},
	}

	handler := fakeHandler(silentApplier{}, nodes)

	// A hook call carries the timeout of its registration as the deadline of its context; a shorter
	// one than the default keeps the test quick.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(ctx, canUpdateMachineSetRequest(
		workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
		workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
		talosConfigTemplateRaw("talosconfig-1", map[string]any{"talosVersion": "v1.12.12", "data": baseConfig}),
		talosConfigTemplateRaw("talosconfig-2", map[string]any{"talosVersion": "v1.12.12", "data": machineEnvConfig}),
		infraMachineTemplate("infra-template", "talos-image"),
	), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())
	g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty())
	g.Expect(ctx.Err()).To(BeNil(), "the hook answered while the caller was still waiting for it")
}

// TestCanUpdateMachineSetFailsForAnInstallerChangeANodeDoesNotDecide checks that an installer change
// fails the hook while one node of the machine set does not report the Talos image it runs. A
// refusal would be cached by Cluster API, which then replaces every Machine of the set.
func TestCanUpdateMachineSetFailsForAnInstallerChangeANodeDoesNotDecide(t *testing.T) {
	g := NewWithT(t)

	healthy := TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}

	unreachable := newFakeApplier()
	unreachable.image = healthy
	unreachable.imageErrors = map[string]error{"10.0.0.6": errors.New("connection refused while reading the Talos version of 10.0.0.6")}

	noVersion := newFakeApplier()

	for _, test := range []struct {
		name    string
		applier Applier
		message string
	}{
		{name: "a node that cannot be reached", applier: unreachable, message: "connection refused"},
		{name: "a node that answers nothing until the deadline of the hook", applier: silentApplier{}, message: "did not answer"},
		{name: "a node that reports no Talos version", applier: noVersion, message: "does not report the Talos version it runs"},
	} {
		handler := fakeHandler(test.applier, &machineSetNodes{
			fakeMetadata: clusterMetadata(),
			machines: []machineSetNode{
				{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
				{name: "worker-2", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.6"}}},
			},
		})

		// A hook call carries the timeout of its registration as the deadline of its context; a
		// shorter one than the default keeps the silent node quick.
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(ctx, canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			talosConfigTemplate("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")),
			talosConfigTemplate("talosconfig-2", installerConfig("aaaaaaaa", "v1.14.5")),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure), test.name)
		g.Expect(resp.Message).To(ContainSubstring(test.message), test.name)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)
		g.Expect(ctx.Err()).To(BeNil(), "%s: the hook answered while the caller was still waiting for it", test.name)

		cancel()
	}
}

// metadataTagPatch is the strategic patch of a Metal3/CAPM3 TalosConfigTemplate: the hostname of the
// machine comes from the metadata of its infrastructure machine and the content of a file from a
// template variable of the template.
const metadataTagPatch = "machine:\n  network:\n    hostname: {{ .hostname }}\n  files:\n    - path: /var/inplace/first\n      content: {{ .tag }}\n"

// metadataTemplate builds a TalosConfigTemplate with metadataFrom.infrastructureMachine and
// templateVariables, so its machine configuration is only known per Machine.
func metadataTemplate(name string, variables map[string]string) runtime.RawExtension {
	return talosConfigTemplateRaw(name, map[string]any{
		"talosVersion":      "v1.14.0",
		"data":              baseConfig,
		"metadataFrom":      map[string]any{"infrastructureMachine": map[string]any{}},
		"strategicPatches":  []string{metadataTagPatch},
		"templateVariables": variables,
	})
}

// TestCanUpdateMachineSetRendersTheMachineConfigurationOfEachMachine checks the Metal3/CAPM3 case a
// CanUpdateMachineSet request cannot answer from its template alone: metadataFrom.infrastructureMachine
// makes the machine configuration of a Machine depend on the metadata secret of that Machine's
// infrastructure machine, which is named after its infrastructure reference. The hook renders the
// current and the desired configuration of every live Machine of the machine set with that Machine's
// own metadata, DryRun the rendered configuration against that Machine's node, and patches the
// template only when every Machine of the set accepts its configuration with mode
// ApplyConfigurationRequest_NO_REBOOT.
func TestCanUpdateMachineSetRendersTheMachineConfigurationOfEachMachine(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name      string
		machines  []machineSetNode
		metadata  *fakeMetadata
		dryRun    int
		endpoints []string
		hostnames []string
	}{
		{
			name: "one machine with its metadata",
			machines: []machineSetNode{
				{name: "worker-1", infrastructureRef: "infra-worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
			},
			metadata:  clusterMetadata().withMetadata("infra-worker-1-metadata", "hostname: worker-1\n"),
			dryRun:    1,
			endpoints: []string{"10.0.0.5"},
			hostnames: []string{"worker-1"},
		},
		{
			name: "two machines with different metadata",
			machines: []machineSetNode{
				{name: "worker-1", infrastructureRef: "infra-worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
				{name: "worker-2", infrastructureRef: "infra-worker-2", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.6"}}},
			},
			metadata: clusterMetadata().
				withMetadata("infra-worker-1-metadata", "hostname: worker-1\n").
				withMetadata("infra-worker-2-metadata", "hostname: worker-2\n"),
			dryRun:    2,
			endpoints: []string{"10.0.0.5", "10.0.0.6"},
			hostnames: []string{"worker-1", "worker-2"},
		},
	} {
		applier := newFakeApplier()
		handler := fakeHandler(applier, &machineSetNodes{fakeMetadata: test.metadata, machines: test.machines})

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(
			workerMachineSet("workers", "v1.33.1", "talosconfig-1"),
			workerMachineSet("workers", "v1.33.1", "talosconfig-2"),
			metadataTemplate("talosconfig-1", map[string]string{"tag": "first"}),
			metadataTemplate("talosconfig-2", map[string]string{"tag": "second"}),
			infraMachineTemplate("infra-template", "talos-image"),
		), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.name)
		g.Expect(resp.Message).To(BeEmpty(), test.name)

		ops := unmarshalPatch(resp.BootstrapConfigTemplatePatch.Patch)
		g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/template/spec/templateVariables", Value: map[string]any{"tag": "second"}}), test.name)

		g.Expect(applier.dryRunRuns).To(Equal(test.dryRun), test.name)
		g.Expect(applier.endpoints).To(Equal(test.endpoints), test.name)

		for _, hostname := range test.hostnames {
			g.Expect(applier.dryRunConfigs).To(ContainElement(ContainSubstring("hostname: "+hostname)), test.name)
			g.Expect(applier.dryRunConfigs).To(ContainElement(ContainSubstring("content: second")), test.name)
		}

		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.InfrastructureMachineTemplatePatch.Patch).To(BeEmpty(), test.name)
	}
}

// TestCanUpdateMachineSetFailsWhileTheMetadataIsPending checks the two phases of the Metal3/CAPM3
// bootstrap: the metadata secret an infrastructure machine points at is created after the bootstrap
// data, so a Machine of the machine set whose metadata secret does not exist yet has a machine
// configuration nobody knows. The hook then approves no configuration that leaves the templated
// patches out, and it never answers that the machine configuration does not change: the change is
// unknown, not absent. The hook fails, and Cluster API retries until the secret is there: a refusal
// would replace every Machine of the set, not only the one still being provisioned.
func TestCanUpdateMachineSetFailsWhileTheMetadataIsPending(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name     string
		machines []machineSetNode
		metadata *fakeMetadata
	}{
		{
			name: "the metadata of the only machine is missing",
			machines: []machineSetNode{
				{name: "worker-1", infrastructureRef: "infra-worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
			},
			metadata: clusterMetadata(),
		},
		{
			name: "one machine has its metadata, the other does not",
			machines: []machineSetNode{
				{name: "worker-1", infrastructureRef: "infra-worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
				{name: "worker-2", infrastructureRef: "infra-worker-2", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.6"}}},
			},
			metadata: clusterMetadata().withMetadata("infra-worker-1-metadata", "hostname: worker-1\n"),
		},
	} {
		current, desired := workerMachineSet("workers", "v1.33.1", "talosconfig-1"), workerMachineSet("workers", "v1.33.1", "talosconfig-2")
		currentTemplate, desiredTemplate := metadataTemplate("talosconfig-1", map[string]string{"tag": "first"}), metadataTemplate("talosconfig-2", map[string]string{"tag": "second"})

		applier := newFakeApplier()
		nodes := &machineSetNodes{fakeMetadata: test.metadata, machines: test.machines}
		handler := fakeHandler(applier, nodes)

		resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
		handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(current, desired, currentTemplate, desiredTemplate, infraMachineTemplate("infra-template", "talos-image")), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure), test.name)
		g.Expect(resp.Message).To(ContainSubstring("the metadata of the machine configuration is not available yet"), test.name)
		g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty(), test.name)
		g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty(), test.name)

		// A machine whose metadata is pending has no machine configuration to DryRun, so the hook
		// never asks its node.
		for _, node := range test.machines {
			machineMetadata := test.metadata.secrets[node.infrastructureRef+"-metadata"]

			if machineMetadata == nil {
				for _, address := range node.addresses {
					g.Expect(applier.endpoints).NotTo(ContainElement(address.Address), test.name+": the machine "+node.name+" has no machine configuration to DryRun")
				}
			}

			plan, err := handler.planInPlaceUpdate(context.Background(), currentTemplate, desiredTemplate, machineOfSet(current, nodeMachine(node)), machineOfSet(desired, nodeMachine(node)))

			if machineMetadata != nil {
				g.Expect(err).ToNot(HaveOccurred(), test.name)
				g.Expect(plan.reason).To(BeEmpty(), test.name+": the machine "+node.name+" has its metadata, so its configuration can be updated in place")

				continue
			}

			g.Expect(err).To(MatchError(errMetadataPending), test.name+": the metadata of machine "+node.name+" is not available yet")
			g.Expect(plan.unchanged).To(BeFalse(), test.name)
		}
	}
}

// TestCanUpdateMachineSetFromTheTemplateRollsOutWhileTheMetadataIsPending checks a handler without a reader of
// the Machines: it plans the machine set from its template, which has no metadata secret, so the machine
// configuration is not known. With no node to update the hook refuses, and Cluster API rolls the set out.
func TestCanUpdateMachineSetFromTheTemplateRollsOutWhileTheMetadataIsPending(t *testing.T) {
	g := NewWithT(t)

	current, desired := workerMachineSet("workers", "v1.33.1", "talosconfig-1"), workerMachineSet("workers", "v1.33.1", "talosconfig-2")
	currentTemplate, desiredTemplate := metadataTemplate("talosconfig-1", map[string]string{"tag": "first"}), metadataTemplate("talosconfig-2", map[string]string{"tag": "second"})

	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(current, desired, currentTemplate, desiredTemplate, infraMachineTemplate("infra-template", "talos-image")), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())
	g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(BeZero())
}

// TestCanUpdateMachineSetSkipsMachinesBeingDeleted checks that a Machine being deleted, whose metadata secret
// may be gone, does not hold the in-place update of the other Machines of its set.
func TestCanUpdateMachineSetSkipsMachinesBeingDeleted(t *testing.T) {
	g := NewWithT(t)

	current, desired := workerMachineSet("workers", "v1.33.1", "talosconfig-1"), workerMachineSet("workers", "v1.33.1", "talosconfig-2")
	currentTemplate, desiredTemplate := metadataTemplate("talosconfig-1", map[string]string{"tag": "first"}), metadataTemplate("talosconfig-2", map[string]string{"tag": "second"})

	applier := newFakeApplier()
	handler := fakeHandler(applier, &machineSetNodes{
		fakeMetadata: clusterMetadata().withMetadata("infra-worker-1-metadata", "hostname: worker-1\n"),
		machines: []machineSetNode{
			{name: "worker-1", infrastructureRef: "infra-worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
			{name: "worker-2", infrastructureRef: "infra-worker-2", deleting: true, addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.6"}}},
		},
	})

	resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
	handler.CanUpdateMachineSet(context.Background(), canUpdateMachineSetRequest(current, desired, currentTemplate, desiredTemplate, infraMachineTemplate("infra-template", "talos-image")), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), resp.Message)
	g.Expect(resp.BootstrapConfigTemplatePatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.endpoints).To(ConsistOf("10.0.0.5"))
}
