// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
)

// guardControlPlane returns the four Machine control plane of a rolling update with maxSurge 1: the three
// Machines of the control plane plus the surge Machine the rollout created. The Machines named in upToDate
// already match the TalosControlPlane spec, the rest do not.
func guardControlPlane(ctx context.Context, tcp *controlplanev1.TalosControlPlane, identity *fakeTalosIdentity, upToDate []string) (*clusterv1.Cluster, *ControlPlane, map[string]*fakeTalosNode, error) {
	cluster, controlPlane, nodes, err := stabilityTestControlPlane(ctx, tcp, identity)
	if err != nil {
		return nil, nil, nil, err
	}

	surgeNode, err := newFakeTalosNode(ctx, identity)
	if err != nil {
		return nil, nil, nil, err
	}

	surge := newControlPlaneMachine("cp-4", inFailureDomain("c"), createdAt(3*time.Minute))
	surge.Namespace = metav1.NamespaceDefault
	surge.Status.NodeRef = clusterv1.MachineNodeReference{Name: "node-cp-4"}
	surge.Status.Addresses = clusterv1.MachineAddresses{
		{Type: clusterv1.MachineInternalIP, Address: surgeNode.addr},
	}

	nodes["cp-4"] = surgeNode
	controlPlane.Machines[surge.Name] = surge
	cluster.Status.FailureDomains = controlPlaneDomains("a", "b", "c")

	for _, name := range upToDate {
		controlPlane.Machines[name].Spec.Version = currentVersion
	}

	return cluster, controlPlane, nodes, nil
}

// TestUpgradeControlPlaneInPlaceOnlyWhileMachinesAreUpToDate checks that a control plane Machine is updated
// in place only while fewer Machines are up to date than the TalosControlPlane wants. Once the desired
// number of Machines is up to date, the picked Machine is scaled down instead, and the in-place update is
// never reached.
func TestUpgradeControlPlaneInPlaceOnlyWhileMachinesAreUpToDate(t *testing.T) {
	tests := []struct {
		name             string
		gate             bool
		upToDate         []string
		wantScaledDown   string
		wantInPlace      string
		wantRequeueAfter time.Duration
		wantCondition    string
	}{
		{
			name:             "scale down the picked Machine once every desired Machine is up to date",
			gate:             true,
			upToDate:         []string{"cp-1", "cp-2", "cp-4"},
			wantScaledDown:   "cp-3",
			wantRequeueAfter: 5 * time.Second,
			wantCondition:    "Scaling down control plane to 3 replicas (actual 4)",
		},
		{
			name:        "update the picked Machine in place while Machines are still out of date",
			gate:        true,
			upToDate:    []string{"cp-1", "cp-4"},
			wantInPlace: "cp-2",
		},
		{
			name:             "roll out the picked Machine with the feature gate off",
			gate:             false,
			upToDate:         []string{"cp-1", "cp-2", "cp-4"},
			wantScaledDown:   "cp-3",
			wantRequeueAfter: 5 * time.Second,
			wantCondition:    "Scaling down control plane to 3 replicas (actual 4)",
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
				g.Expect(result.IsZero()).To(BeTrue())
				g.Expect(canUpdateMachineCalled).To(Equal([]string{tt.wantInPlace}), "CanUpdateMachine is called for the picked Machine")
				g.Expect(inPlaceUpdateTriggered).To(Equal(tt.wantInPlace), "the in-place update of the picked Machine is triggered")
			} else {
				g.Expect(canUpdateMachineCalled).To(BeEmpty(), "no in-place update is tried once the control plane is up to date")
				g.Expect(inPlaceUpdateTriggered).To(Equal(""), "no in-place update is triggered once the control plane is up to date")

				machine := &clusterv1.Machine{}
				err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: tt.wantScaledDown}, machine)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the picked Machine is scaled down instead of updated in place")

				node := &corev1.Node{}
				err = c.Get(ctx, client.ObjectKey{Name: "node-" + tt.wantScaledDown}, node)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the node of the scaled down Machine is deleted")

				g.Expect(result.RequeueAfter).To(Equal(tt.wantRequeueAfter))

				condition := conditions.Get(tcp, string(controlplanev1.ResizedCondition))
				g.Expect(condition).NotTo(BeNil())
				g.Expect(condition.Message).To(Equal(tt.wantCondition))
			}

			for name, machine := range controlPlane.Machines {
				if name == tt.wantScaledDown || name == tt.wantInPlace {
					continue
				}

				g.Expect(machine.Annotations).NotTo(HaveKey(clusterv1.UpdateInProgressAnnotation), "the other Machines are not updated in place")
			}
		})
	}
}
