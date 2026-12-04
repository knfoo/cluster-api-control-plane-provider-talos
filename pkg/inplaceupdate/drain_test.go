// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// TestMovablePodsKeepsDaemonSetWorkloadOnTheNode checks that a drain moves only the pods it can: a
// pod owned by a DaemonSet is not moved, and neither is a pod owned by no workload.
func TestMovablePodsKeepsDaemonSetWorkloadOnTheNode(t *testing.T) {
	g := NewWithT(t)

	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "kube-proxy", Namespace: "kube-system", OwnerReferences: []metav1.OwnerReference{{Kind: daemonSetKind, Name: "kube-proxy"}}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "kube-proxy-x7", Namespace: "kube-system", Annotations: map[string]string{corev1.MirrorPodAnnotationKey: "3f2a1c9b"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "coredns", Namespace: "kube-system", OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "coredns"}}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "nginx", Namespace: "default"}},
	}

	moved := movablePods(pods)
	g.Expect(moved).To(HaveLen(2))
	g.Expect(moved[0].Name).To(Equal("coredns"))
	g.Expect(moved[1].Name).To(Equal("nginx"))
}

// TestDrainOfANodeWithOnlyMirrorAndDaemonSetPodsEvictsNothing checks that a control plane node whose
// only pods are a mirror pod and a DaemonSet pod is drained without either pod being moved: the
// mirror pod carries the mirror annotation, and a node with nothing to move is drained.
func TestDrainOfANodeWithOnlyMirrorAndDaemonSetPodsEvictsNothing(t *testing.T) {
	g := NewWithT(t)

	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{
			Name:        "kube-apiserver-e2e-control-plane-k8rnt",
			Namespace:   "kube-system",
			Annotations: map[string]string{corev1.MirrorPodAnnotationKey: "6a4b2f1c9d"},
		}},
		{ObjectMeta: metav1.ObjectMeta{
			Name:            "kube-proxy-pltv9",
			Namespace:       "kube-system",
			OwnerReferences: []metav1.OwnerReference{{Kind: daemonSetKind, Name: "kube-proxy"}},
		}},
	}

	g.Expect(movablePods(pods)).To(BeEmpty(), "neither the mirror pod nor the DaemonSet pod is moved")
	g.Expect(podsNotMoved(pods, map[string]bool{})).To(BeEmpty(), "the node has no pod left to move, so it is drained")
}

// TestDrainWaitsForBudgetsAndForItsWindow checks that an eviction the API rejects because a
// PodDisruptionBudget is not satisfied, and a drain that ran out of its window, both make the hook
// wait before it reboots the node; any other failure is the drain giving up.
func TestDrainWaitsForBudgetsAndForItsWindow(t *testing.T) {
	g := NewWithT(t)

	g.Expect(drainHasToWait(apierrors.NewTooManyRequests("too many requests", 0), context.Background())).To(BeTrue(), "a PodDisruptionBudget that is not satisfied is waited for")

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	time.Sleep(2 * time.Millisecond)

	g.Expect(drainHasToWait(errors.New("the connection to the node was reset"), ctx)).To(BeTrue(), "the drain ran out of its window")
	g.Expect(drainHasToWait(apierrors.NewBadRequest("the node does not exist"), context.Background())).To(BeFalse(), "a drain the API rejects outright is not a reason to wait")
}

// TestPodsNotMovedIgnoresAPodKubeletWroteBack checks that a drain does not wait forever on a pod it
// already evicted: the kube-apiserver of a control plane node is a static pod, and kubelet reports it
// back to the API as soon as the eviction removes it. A pod the drain has not evicted, and one whose
// eviction never happened, are still on the node.
func TestPodsNotMovedIgnoresAPodKubeletWroteBack(t *testing.T) {
	g := NewWithT(t)

	apiserver := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "kube-apiserver-e2e-control-plane-k8rnt", Namespace: "kube-system"}}
	coredns := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "coredns-559f6c778d-479j9", Namespace: "kube-system"}}

	evicted := map[string]bool{podKey(apiserver): true}

	g.Expect(podsNotMoved([]corev1.Pod{apiserver, coredns}, evicted)).To(HaveLen(1))
	g.Expect(podsNotMoved([]corev1.Pod{apiserver}, evicted)).To(BeEmpty(), "the static pod kubelet wrote back is not a pod still waiting to move")
	g.Expect(podsNotMoved([]corev1.Pod{apiserver, coredns}, map[string]bool{})).To(HaveLen(2), "nothing was evicted yet")
}

// TestNodeMatchesMachineAddresses checks that the node of a machine is found by the addresses the
// infrastructure provider reported for it.
func TestNodeMatchesMachineAddresses(t *testing.T) {
	g := NewWithT(t)

	node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "control-plane-1"},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}},
		},
	}

	g.Expect(nodeMatches(node, []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}})).To(BeTrue())
	g.Expect(nodeMatches(node, []clusterv1.MachineAddress{{Type: clusterv1.MachineExternalIP, Address: "192.168.0.1"}})).To(BeFalse())
	g.Expect(nodeMatches(corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}, []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}})).To(BeFalse())
}

// TestNodeNotReady checks that a node is back in service only when it is Ready and, on a control
// plane, its kube-apiserver, kube-controller-manager and kube-scheduler pods are Ready too.
func TestNodeNotReady(t *testing.T) {
	node := func(ready corev1.ConditionStatus) corev1.Node {
		return corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "cp-1"},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}},
		}
	}
	pod := func(name string, ready corev1.ConditionStatus) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceSystem},
			Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}}},
		}
	}
	allReady := []corev1.Pod{
		pod("kube-apiserver-cp-1", corev1.ConditionTrue),
		pod("kube-controller-manager-cp-1", corev1.ConditionTrue),
		pod("kube-scheduler-cp-1", corev1.ConditionTrue),
	}

	for _, tc := range []struct {
		name         string
		node         corev1.Node
		pods         []corev1.Pod
		controlPlane bool
		want         string
	}{
		{"a NotReady worker", node(corev1.ConditionFalse), nil, false, `node "cp-1" is not Ready`},
		{"a node with no Ready condition", corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cp-1"}}, nil, false, `node "cp-1" is not Ready`},
		{"a Ready worker", node(corev1.ConditionTrue), nil, false, ""},
		{"a NotReady control plane", node(corev1.ConditionFalse), allReady, true, `node "cp-1" is not Ready`},
		{"a control plane without its scheduler pod", node(corev1.ConditionTrue), allReady[:2], true, "pod kube-system/kube-scheduler-cp-1 does not exist"},
		{"a control plane whose controller-manager is not Ready", node(corev1.ConditionTrue), []corev1.Pod{
			allReady[0], pod("kube-controller-manager-cp-1", corev1.ConditionFalse), allReady[2],
		}, true, "pod kube-system/kube-controller-manager-cp-1 is not Ready"},
		{"a control plane whose pods are all Ready", node(corev1.ConditionTrue), allReady, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(nodeNotReady(tc.node, tc.pods, tc.controlPlane)).To(Equal(tc.want))
		})
	}
}
