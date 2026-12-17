// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	utilfeature "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/feature"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/pkg/inplaceupdate"
)

// TestUpgradeControlPlaneHoldsMachinesWithPreUpdateHook checks that a Machine with a pre-update hook annotation
// is neither updated in place nor deleted by a rolling update, with or without the InPlaceUpdates feature gate,
// while the rollout goes on with the Machines that are not held.
func TestUpgradeControlPlaneHoldsMachinesWithPreUpdateHook(t *testing.T) {
	tests := []struct {
		name          string
		gate          bool
		upToDate      []string
		held          []string
		deleteMachine string
		wantInPlace   string
		wantCondition string
		conditionType string
	}{
		{
			name:          "wait when every Machine that is not up to date is held",
			gate:          true,
			upToDate:      []string{"cp-1", "cp-4"},
			held:          []string{"cp-2", "cp-3"},
			wantCondition: "Waiting for the pre-update hooks of machines cp-2, cp-3",
			conditionType: controlplanev1.MachinesSpecUpToDateCondition,
		},
		{
			name:        "update the Machine that is not held in place",
			gate:        true,
			upToDate:    []string{"cp-1", "cp-4"},
			held:        []string{"cp-2"},
			wantInPlace: "cp-3",
		},
		{
			name:          "do not scale down a held Machine once every other Machine is up to date",
			gate:          true,
			upToDate:      []string{"cp-1", "cp-2", "cp-4"},
			held:          []string{"cp-3"},
			wantCondition: "Waiting for the pre-update hooks of machines cp-3",
			conditionType: controlplanev1.MachinesSpecUpToDateCondition,
		},
		{
			name:          "do not roll out a held Machine with the feature gate off",
			gate:          false,
			upToDate:      []string{"cp-1", "cp-2", "cp-4"},
			held:          []string{"cp-3"},
			wantCondition: "Waiting for the pre-update hooks of machines cp-3",
			conditionType: controlplanev1.MachinesSpecUpToDateCondition,
		},
		{
			name:          "do not scale down a held Machine the scale down picks from the whole control plane",
			gate:          false,
			upToDate:      []string{"cp-1", "cp-4"},
			held:          []string{"cp-2"},
			deleteMachine: "cp-2",
			wantCondition: "Waiting for the pre-update hooks of machines cp-2",
			conditionType: controlplanev1.ResizedCondition,
		},
	}

	identity, err := newFakeTalosIdentity()
	if err != nil {
		t.Fatalf("failed to create the fake Talos certificates: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			if tt.gate {
				utilfeature.SetFeatureGateDuringTest(t, feature.Gates, feature.InPlaceUpdates, true)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			tcp := &controlplanev1.TalosControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp",
					Namespace: metav1.NamespaceDefault,
					Labels:    map[string]string{"cluster.x-k8s.io/cluster-name": "test-cluster"},
				},
				Spec: controlplanev1.TalosControlPlaneSpec{
					Version:  currentVersion,
					Replicas: ptr.To[int32](3),
					MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
						Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
							InfrastructureRef: clusterv1.ContractVersionedObjectReference{
								APIGroup: "infrastructure.cluster.x-k8s.io",
								Kind:     inPlaceInfraTemplateKind,
								Name:     "infra-machine-template",
							},
						},
					},
					ControlPlaneConfig: controlplanev1.ControlPlaneConfig{
						ControlPlaneConfig: cabptv1.TalosConfigSpec{
							Data: "talosconfig of the control plane",
						},
					},
					RolloutStrategy: &controlplanev1.RolloutStrategy{
						Type:          controlplanev1.RollingUpdateStrategyType,
						RollingUpdate: &controlplanev1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt(1))},
					},
				},
			}

			cluster, controlPlane, nodes, err := guardControlPlane(ctx, tcp, identity, tt.upToDate)
			g.Expect(err).ToNot(HaveOccurred())

			for name, node := range nodes {
				node.finishedBoot(name)
			}

			for _, name := range tt.held {
				controlPlane.Machines[name].Annotations = map[string]string{
					inplaceupdate.PreUpdateHookAnnotationPrefix + "/maintenance-window": "",
				}
			}

			if tt.deleteMachine != "" {
				controlPlane.Machines[tt.deleteMachine].Annotations[clusterv1.DeleteMachineAnnotation] = ""
			}

			conditions.Set(tcp, metav1.Condition{
				Type:    string(controlplanev1.EtcdClusterHealthyCondition),
				Status:  metav1.ConditionTrue,
				Reason:  "EtcdHealthy",
				Message: "etcd is healthy",
			})

			scheme := runtime.NewScheme()
			g.Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
			g.Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(controlplanev1.AddToScheme(scheme)).To(Succeed())

			objs := []client.Object{
				cluster,
				tcp,
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "test-cluster-talosconfig", Namespace: metav1.NamespaceDefault},
					Data:       map[string][]byte{"talosconfig": []byte(nodes["cp-1"].talosconfig(identity))},
				},
			}

			for _, machine := range controlPlane.Machines {
				objs = append(objs, machine, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: machine.Status.NodeRef.Name},
				})
			}

			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()

			var canUpdateMachineCalled []string
			var inPlaceUpdateTriggered string

			r := &TalosControlPlaneReconciler{
				Client:       c,
				APIReader:    c,
				Log:          logr.Discard(),
				ClusterCache: clustercache.NewFakeClusterCache(c, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: cluster.Name}),
				etcd:         &fakeEtcd{client: c, members: etcdMembersFor("cp-1", "cp-2", "cp-3", "cp-4")},
				overrideCanUpdateMachine: func(_ context.Context, machine *clusterv1.Machine) (bool, error) {
					canUpdateMachineCalled = append(canUpdateMachineCalled, machine.Name)

					return true, nil
				},
				overrideTriggerInPlaceUpdate: func(_ context.Context, machine *clusterv1.Machine, _ UpToDateResult) error {
					inPlaceUpdateTriggered = machine.Name

					return nil
				},
			}

			result, err := r.upgradeControlPlane(ctx, cluster, tcp, controlPlane, controlPlane.MachinesNeedingRollout())
			g.Expect(err).ToNot(HaveOccurred())

			if tt.wantInPlace != "" {
				g.Expect(canUpdateMachineCalled).To(Equal([]string{tt.wantInPlace}), "CanUpdateMachine is called only for the Machine that is not held")
				g.Expect(inPlaceUpdateTriggered).To(Equal(tt.wantInPlace))
			} else {
				g.Expect(result.RequeueAfter).To(Equal(preUpdateHookRequeue))
				g.Expect(canUpdateMachineCalled).To(BeEmpty(), "no in-place update is tried on a held Machine")
				g.Expect(inPlaceUpdateTriggered).To(BeEmpty())

				condition := conditions.Get(tcp, tt.conditionType)
				g.Expect(condition).NotTo(BeNil())
				g.Expect(condition.Message).To(Equal(tt.wantCondition))
			}

			for _, name := range tt.held {
				machine := &clusterv1.Machine{}
				g.Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: name}, machine)).To(Succeed(), "a held Machine is not deleted")
				g.Expect(machine.Annotations).NotTo(HaveKey(clusterv1.UpdateInProgressAnnotation), "a held Machine is not updated in place")
				g.Expect(machine.Annotations).NotTo(HaveKey(etcdLeavingAnnotation), "a held Machine does not leave etcd")

				node := &corev1.Node{}
				g.Expect(c.Get(ctx, client.ObjectKey{Name: "node-" + name}, node)).To(Succeed(), "the node of a held Machine is not deleted")
			}
		})
	}
}

// TestUpgradeControlPlaneCreatesAMissingReplicaWhileMachinesAreHeld checks that a rolling update creates a
// missing replica although every Machine that is left is held by a pre-update hook, and that it still waits
// for the hooks before it surges.
func TestUpgradeControlPlaneCreatesAMissingReplicaWhileMachinesAreHeld(t *testing.T) {
	tests := []struct {
		name        string
		machines    []string
		wantScaleUp bool
	}{
		{
			name:        "create the third Machine when the two that are left are held",
			machines:    []string{"cp-1", "cp-2"},
			wantScaleUp: true,
		},
		{
			name:     "do not surge when all three Machines are held",
			machines: []string{"cp-1", "cp-2", "cp-3"},
		},
	}

	identity, err := newFakeTalosIdentity()
	if err != nil {
		t.Fatalf("failed to create the fake Talos certificates: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			utilfeature.SetFeatureGateDuringTest(t, feature.Gates, feature.InPlaceUpdates, true)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			tcp := &controlplanev1.TalosControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp",
					Namespace: metav1.NamespaceDefault,
					Labels:    map[string]string{"cluster.x-k8s.io/cluster-name": "test-cluster"},
				},
				Spec: controlplanev1.TalosControlPlaneSpec{
					Version:  currentVersion,
					Replicas: ptr.To[int32](3),
					MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
						Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
							InfrastructureRef: clusterv1.ContractVersionedObjectReference{
								APIGroup: "infrastructure.cluster.x-k8s.io",
								Kind:     inPlaceInfraTemplateKind,
								Name:     "infra-machine-template",
							},
						},
					},
					RolloutStrategy: &controlplanev1.RolloutStrategy{
						Type:          controlplanev1.RollingUpdateStrategyType,
						RollingUpdate: &controlplanev1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt(1))},
					},
				},
			}

			cluster, controlPlane, _, err := guardControlPlane(ctx, tcp, identity, nil)
			g.Expect(err).ToNot(HaveOccurred())

			for name, machine := range controlPlane.Machines {
				if !slices.Contains(tt.machines, name) {
					delete(controlPlane.Machines, name)

					continue
				}

				machine.Annotations = map[string]string{
					inplaceupdate.PreUpdateHookAnnotationPrefix + "/maintenance-window": "",
				}
			}

			g.Expect(controlPlane.MachinesNeedingRollout().Names()).To(ConsistOf(tt.machines))

			scheme := runtime.NewScheme()
			g.Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
			g.Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(controlplanev1.AddToScheme(scheme)).To(Succeed())

			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, tcp).Build()

			r := &TalosControlPlaneReconciler{Client: c, APIReader: c, Log: logr.Discard()}

			// No infrastructure template exists, so no Machine is created: the test reads which way the
			// rollout went from the conditions.
			result, err := r.upgradeControlPlane(ctx, cluster, tcp, controlPlane, controlPlane.MachinesNeedingRollout())

			resized := conditions.Get(tcp, controlplanev1.ResizedCondition)
			waiting := conditions.Get(tcp, controlplanev1.MachinesSpecUpToDateCondition)

			g.Expect(err).ToNot(HaveOccurred())

			if tt.wantScaleUp {
				g.Expect(resized).NotTo(BeNil())
				g.Expect(resized.Reason).To(Equal(controlplanev1.ScalingUpReason))
				g.Expect(resized.Message).To(Equal("Scaling up control plane to 3 replicas (actual 2)"))
				g.Expect(waiting).To(BeNil(), "the rollout does not wait for the pre-update hooks")

				return
			}

			g.Expect(result.RequeueAfter).To(Equal(preUpdateHookRequeue))
			g.Expect(resized).To(BeNil(), "no Machine is surged")
			g.Expect(waiting).NotTo(BeNil())
			g.Expect(waiting.Message).To(Equal("Waiting for the pre-update hooks of machines cp-1, cp-2, cp-3"))
		})
	}
}
