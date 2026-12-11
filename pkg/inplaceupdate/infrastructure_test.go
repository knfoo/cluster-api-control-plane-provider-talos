// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"encoding/json"
	"testing"

	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

func metal3Image(version string) map[string]any {
	return map[string]any{
		"url":          "http://images.example.com/talos-" + version + ".raw",
		"checksum":     "http://images.example.com/talos-" + version + ".raw.sha256sum",
		"checksumType": "sha256",
		"format":       "raw",
	}
}

func metal3Object(kind, name string, spec map[string]any) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "infrastructure.cluster.x-k8s.io/v1beta1",
		"kind":       kind,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

func metal3MachineSpec(version, dataTemplate string) map[string]any {
	return map[string]any{
		"image":        metal3Image(version),
		"dataTemplate": map[string]any{"name": dataTemplate},
	}
}

func metal3MachineTemplateSpec(version, dataTemplate string) map[string]any {
	return map[string]any{"template": map[string]any{"spec": metal3MachineSpec(version, dataTemplate)}}
}

// TestCanUpdateMachineProvisioningOnlyInfrastructureFields checks that a change of the disk image of a
// Metal3Machine is patched in place, on its own or together with a change the node applies in place,
// and that it rolls the Machine out together with any other infrastructure change.
func TestCanUpdateMachineProvisioningOnlyInfrastructureFields(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name           string
		current        runtime.RawExtension
		desired        runtime.RawExtension
		desiredVersion string
		kind           string
		desiredInfra   map[string]any
		inPlace        bool
		// configUnchanged is an image change alone: only the infrastructure object is patched.
		configUnchanged bool
	}{
		{
			name:           "with a Talos upgrade",
			current:        talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")),
			desired:        talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
			desiredVersion: "v1.33.1",
			kind:           "Metal3Machine",
			desiredInfra:   metal3MachineSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:           "with a Kubernetes version change",
			current:        talosConfig("talosconfig-1", baseConfig),
			desired:        talosConfig("talosconfig-1", baseConfig),
			desiredVersion: "v1.34.0",
			kind:           "Metal3Machine",
			desiredInfra:   metal3MachineSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:           "with a machine configuration change",
			current:        talosConfig("talosconfig-1", baseConfig),
			desired:        talosConfig("talosconfig-1", changedConfig),
			desiredVersion: "v1.33.1",
			kind:           "Metal3Machine",
			desiredInfra:   metal3MachineSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:            "alone",
			current:         talosConfig("talosconfig-1", baseConfig),
			desired:         talosConfig("talosconfig-1", baseConfig),
			desiredVersion:  "v1.33.1",
			kind:            "Metal3Machine",
			desiredInfra:    metal3MachineSpec("v1.14.5", "data"),
			inPlace:         true,
			configUnchanged: true,
		},
		{
			name:           "with another Metal3Machine field",
			current:        talosConfig("talosconfig-1", baseConfig),
			desired:        talosConfig("talosconfig-1", changedConfig),
			desiredVersion: "v1.33.1",
			kind:           "Metal3Machine",
			desiredInfra:   metal3MachineSpec("v1.14.5", "other-data"),
		},
		{
			name:           "of an unknown kind",
			current:        talosConfig("talosconfig-1", baseConfig),
			desired:        talosConfig("talosconfig-1", changedConfig),
			desiredVersion: "v1.33.1",
			kind:           "OtherMachine",
			desiredInfra:   metal3MachineSpec("v1.14.5", "data"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			applier.node = controlPlaneNode()
			applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
			handler := fakeHandler(applier, clusterMetadata())

			req := canUpdateRequest(test.current, test.desired, "", "v1.33.1", test.desiredVersion)
			req.Current.Machine.Spec.InfrastructureRef.Kind = test.kind
			req.Desired.Machine.Spec.InfrastructureRef.Kind = test.kind
			req.Current.InfrastructureMachine = metal3Object(test.kind, "infra-machine", metal3MachineSpec("v1.14.4", "data"))
			req.Desired.InfrastructureMachine = metal3Object(test.kind, "infra-machine", test.desiredInfra)

			resp := &runtimehooksv1.CanUpdateMachineResponse{}
			handler.CanUpdateMachine(context.Background(), req, resp)

			g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), resp.Message)

			if !test.inPlace {
				g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
				g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
				g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())

				return
			}

			g.Expect(resp.BootstrapConfigPatch.IsDefined() || resp.MachinePatch.IsDefined()).To(Equal(!test.configUnchanged))
			g.Expect(resp.InfrastructureMachinePatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
			g.Expect(unmarshalPatch(resp.InfrastructureMachinePatch.Patch)).To(Equal([]jsonPatchOp{
				{Op: "replace", Path: "/spec/image", Value: metal3Image("v1.14.5")},
			}))
		})
	}
}

// TestCanUpdateMachineSetProvisioningOnlyInfrastructureFields checks that a new Metal3MachineTemplate
// that changes only the disk image is patched in place, on its own or together with a change the
// nodes apply in place, and that it rolls the MachineSet out together with any other infrastructure
// change.
func TestCanUpdateMachineSetProvisioningOnlyInfrastructureFields(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		name           string
		current        string
		desired        string
		desiredVersion string
		kind           string
		desiredInfra   map[string]any
		inPlace        bool
		// configUnchanged is an image change alone: only the infrastructure object is patched.
		configUnchanged bool
	}{
		{
			name:           "with a Talos upgrade",
			current:        installerConfig("aaaaaaaa", "v1.14.4"),
			desired:        installerConfig("aaaaaaaa", "v1.14.5"),
			desiredVersion: "v1.33.1",
			kind:           "Metal3MachineTemplate",
			desiredInfra:   metal3MachineTemplateSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:           "with a Kubernetes version change",
			current:        baseConfig,
			desired:        baseConfig,
			desiredVersion: "v1.34.0",
			kind:           "Metal3MachineTemplate",
			desiredInfra:   metal3MachineTemplateSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:           "with a machine configuration change",
			current:        baseConfig,
			desired:        changedConfig,
			desiredVersion: "v1.33.1",
			kind:           "Metal3MachineTemplate",
			desiredInfra:   metal3MachineTemplateSpec("v1.14.5", "data"),
			inPlace:        true,
		},
		{
			name:            "alone",
			current:         baseConfig,
			desired:         baseConfig,
			desiredVersion:  "v1.33.1",
			kind:            "Metal3MachineTemplate",
			desiredInfra:    metal3MachineTemplateSpec("v1.14.5", "data"),
			inPlace:         true,
			configUnchanged: true,
		},
		{
			name:           "with another Metal3MachineTemplate field",
			current:        baseConfig,
			desired:        changedConfig,
			desiredVersion: "v1.33.1",
			kind:           "Metal3MachineTemplate",
			desiredInfra:   metal3MachineTemplateSpec("v1.14.5", "other-data"),
		},
		{
			name:           "of an unknown kind",
			current:        baseConfig,
			desired:        changedConfig,
			desiredVersion: "v1.33.1",
			kind:           "OtherMachineTemplate",
			desiredInfra:   metal3MachineTemplateSpec("v1.14.5", "data"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}

			nodes := &machineSetNodes{
				fakeMetadata: clusterMetadata(),
				machines: []machineSetNode{
					{name: "worker-1", addresses: []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"}}},
				},
			}

			handler := fakeHandler(applier, nodes)

			currentSet := workerMachineSet("workers", "v1.33.1", "talosconfig-1")
			currentSet.Spec.Template.Spec.InfrastructureRef.Kind = test.kind
			desiredSet := workerMachineSet("workers", test.desiredVersion, "talosconfig-2")
			desiredSet.Spec.Template.Spec.InfrastructureRef.Kind = test.kind
			desiredSet.Spec.Template.Spec.InfrastructureRef.Name = "infra-template-2"

			req := canUpdateMachineSetRequest(
				currentSet,
				desiredSet,
				talosConfigTemplate("talosconfig-1", test.current),
				talosConfigTemplate("talosconfig-2", test.desired),
				metal3Object(test.kind, "infra-template", metal3MachineTemplateSpec("v1.14.4", "data")),
			)
			req.Desired.InfrastructureMachineTemplate = metal3Object(test.kind, "infra-template-2", test.desiredInfra)

			resp := &runtimehooksv1.CanUpdateMachineSetResponse{}
			handler.CanUpdateMachineSet(context.Background(), req, resp)

			g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), resp.Message)

			if !test.inPlace {
				g.Expect(resp.BootstrapConfigTemplatePatch.Patch).To(BeEmpty())
				g.Expect(resp.MachineSetPatch.Patch).To(BeEmpty())
				g.Expect(resp.InfrastructureMachineTemplatePatch.Patch).To(BeEmpty())

				return
			}

			g.Expect(resp.BootstrapConfigTemplatePatch.IsDefined() || resp.MachineSetPatch.IsDefined()).To(Equal(!test.configUnchanged))
			g.Expect(resp.InfrastructureMachineTemplatePatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
			g.Expect(unmarshalPatch(resp.InfrastructureMachineTemplatePatch.Patch)).To(Equal([]jsonPatchOp{
				{Op: "replace", Path: "/spec/template/spec/image", Value: metal3Image("v1.14.5")},
			}))
		})
	}
}
