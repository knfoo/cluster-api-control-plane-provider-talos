// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

const healthGateHook = PreUpdateHookAnnotationPrefix + "/health-gate"

// fakeMachineMetadata adds the live Machine the management cluster stores to the fake cluster
// objects: a Machine with the given annotations.
type fakeMachineMetadata struct {
	*fakeMetadata

	annotations map[string]string
}

func (f *fakeMachineMetadata) Machine(_ context.Context, namespace, name string) (*clusterv1.Machine, error) {
	return &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Annotations: f.annotations}}, nil
}

// TestUpdateMachineHeldByPreUpdateHook checks that a pre-update hook annotation on the live Machine
// keeps a configuration change, a Kubernetes version change and a Talos upgrade from starting, and
// that the update starts once the annotation is removed.
func TestUpdateMachineHeldByPreUpdateHook(t *testing.T) {
	for _, tt := range []struct {
		name    string
		version string
		config  string
		setup   func(*fakeApplier)
	}{
		{
			name:    "configuration change",
			version: "v1.33.1",
			config:  changedConfig,
			setup:   func(*fakeApplier) {},
		},
		{
			name:    "Kubernetes version change",
			version: "v1.34.0",
			config:  changedConfig,
			setup: func(applier *fakeApplier) {
				applier.node = controlPlaneNode()
			},
		},
		{
			name:    "Talos upgrade",
			version: "v1.33.1",
			config:  installerConfig("aaaaaaaa", "v1.14.5"),
			setup: func(applier *fakeApplier) {
				applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			applier := newFakeApplier()
			tt.setup(applier)

			metadata := &fakeMachineMetadata{
				fakeMetadata: clusterMetadata(),
				annotations:  map[string]string{healthGateHook: "", "unrelated": "value"},
			}
			handler := fakeHandler(applier, metadata)

			request := &runtimehooksv1.UpdateMachineRequest{
				Desired: runtimehooksv1.UpdateMachineRequestObjects{
					Machine:               machine("control-plane-1", tt.version),
					InfrastructureMachine: infraMachine("talos-image"),
					BootstrapConfig:       talosConfig("talosconfig-1", tt.config),
				},
			}

			held := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, held)

			g.Expect(held.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(held.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
			g.Expect(held.Message).To(ContainSubstring(healthGateHook))
			g.Expect(held.Message).NotTo(ContainSubstring("unrelated"))
			g.Expect(applier.applyRuns).To(BeZero())
			g.Expect(applier.upgrades).To(BeEmpty())

			delete(metadata.annotations, healthGateHook)

			released := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, released)

			g.Expect(released.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(released.Message).NotTo(ContainSubstring(healthGateHook))
			g.Expect(applier.applyRuns).To(Equal(1))
		})
	}
}

// TestUpdateMachineDoesNotHoldAStartedUpdate checks that a pre-update hook annotation added after
// the node took a part of the update does not stop it.
func TestUpdateMachineDoesNotHoldAStartedUpdate(t *testing.T) {
	t.Run("Kubernetes version change", func(t *testing.T) {
		g := NewWithT(t)

		applier := newFakeApplier()
		applier.node = controlPlaneNode()

		metadata := &fakeMachineMetadata{fakeMetadata: clusterMetadata(), annotations: map[string]string{}}
		handler := fakeHandler(applier, metadata)

		request := &runtimehooksv1.UpdateMachineRequest{
			Desired: runtimehooksv1.UpdateMachineRequestObjects{
				Machine:               machine("control-plane-1", "v1.34.0"),
				InfrastructureMachine: infraMachine("talos-image"),
				BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
			},
		}

		first := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, first)

		g.Expect(applier.applyRuns).To(Equal(1))

		metadata.annotations[healthGateHook] = ""

		second := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, second)

		g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(second.Message).NotTo(ContainSubstring(healthGateHook))
		g.Expect(applier.applyRuns).To(Equal(2), "the next Kubernetes component is upgraded")
	})

	t.Run("Talos upgrade", func(t *testing.T) {
		g := NewWithT(t)

		applier := newFakeApplier()
		applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}

		metadata := &fakeMachineMetadata{fakeMetadata: clusterMetadata().withKubeconfig(), annotations: map[string]string{}}
		drainer := &fakeDrainer{}
		handler := fakeHandler(applier, metadata)
		handler.nodeDrainer = drainer

		request := &runtimehooksv1.UpdateMachineRequest{
			Desired: runtimehooksv1.UpdateMachineRequestObjects{
				Machine:               machine("control-plane-1", "v1.33.1"),
				InfrastructureMachine: infraMachine("talos-image"),
				BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
			},
		}

		first := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, first)

		g.Expect(applier.applyRuns).To(Equal(1))
		g.Expect(applier.reboots).To(BeZero())

		metadata.annotations[healthGateHook] = ""
		drainer.drained = true

		second := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, second)

		g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(second.Message).NotTo(ContainSubstring(healthGateHook))

		finishInstalls(handler)

		third := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, third)

		g.Expect(third.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(third.Message).NotTo(ContainSubstring(healthGateHook))
		g.Expect(applier.upgrades).To(HaveLen(1))
		g.Expect(applier.reboots).To(Equal(1), "the node boots the installer it has the machine configuration of")
	})
}

// TestUpdateMachineIgnoresOtherAnnotations checks that only annotations of the pre-update hook
// prefix hold an update.
func TestUpdateMachineIgnoresOtherAnnotations(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	metadata := &fakeMachineMetadata{
		fakeMetadata: clusterMetadata(),
		annotations: map[string]string{
			"pre-drain.delete.hook.machine.cluster.x-k8s.io/health-gate": "",
			PreUpdateHookAnnotationPrefix:                                "",
			PreUpdateHookAnnotationPrefix + ".example.com/health-gate":   "",
		},
	}
	handler := fakeHandler(applier, metadata)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.Message).To(BeEmpty())
	g.Expect(applier.applyRuns).To(Equal(1))
}
