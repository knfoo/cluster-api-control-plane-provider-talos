// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Talos does not cordon or drain a node it reboots, so the hook cordons and drains the node before it
// reboots it and uncordons it once the node runs the installer it installed.
package inplaceupdate

import (
	"context"
	"fmt"
	"strconv"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	"github.com/siderolabs/go-kubernetes/kubernetes"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

const (
	// daemonSetKind is the owner of the pods a drain cannot move.
	daemonSetKind = "DaemonSet"
)

// controlPlaneStaticPods are the static pods of a control-plane node. Their mirror pods are named
// <pod>-<node>.
var controlPlaneStaticPods = []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"}

// NodeDrainer cordons a node of the workload cluster, moves its workload off it and uncordons it
// again when the node runs the Talos installer it installed.
type NodeDrainer interface {
	// Drain cordons the node the machine addresses belong to and evicts the pods that are not owned
	// by a DaemonSet, honouring the PodDisruptionBudgets of the cluster. It reports false when the
	// pods have not all moved: the node is cordoned and the hook has to wait. A machine with no node
	// in the workload cluster has no workload to move and is drained.
	Drain(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) (bool, error)

	// Uncordon lets the node take workload again.
	Uncordon(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) error

	// NotReady reports why the node is not back in service, or an empty string when it is: the node
	// is Ready and, on a control-plane node, so are its kube-apiserver, kube-controller-manager and
	// kube-scheduler pods. A workload cluster API that does not answer is a reason, not an error.
	NotReady(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress, controlPlane bool) (string, error)
}

// NewKubeNodeDrainer builds the drainer that cordons and drains the nodes of the workload clusters
// the extension updates.
func NewKubeNodeDrainer(log logr.Logger) NodeDrainer {
	return &kubeNodeDrainer{log: log}
}

type kubeNodeDrainer struct {
	log logr.Logger
}

func (d *kubeNodeDrainer) Drain(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) (bool, error) {
	client, err := workloadClusterClient(kubeconfig)
	if err != nil {
		return false, err
	}

	defer client.Close()

	node, err := nodeOfAddresses(ctx, client, addresses)
	if err != nil {
		return false, err
	}

	if node == "" {
		// The machine has no node in the workload cluster yet, so nothing runs on it to move.
		return true, nil
	}

	if err := setCordon(ctx, client, node, false); err != nil {
		return false, err
	}

	pods, err := client.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + node})
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			d.log.Info("the drain of the node ran out of its window", "node", node, "retryAfterSeconds", DefaultRetryAfterSeconds)

			return false, nil
		}

		return false, errors.Wrapf(err, "listing the pods of node %q", node)
	}

	// The pods the drain already evicted.
	evicted := map[string]bool{}

	for _, pod := range movablePods(pods.Items) {
		if err := evict(ctx, client, pod); err != nil {
			if drainHasToWait(err, ctx) {
				d.log.Info("the node is not drained yet", "node", node, "pod", pod.Name, "namespace", pod.Namespace, "retryAfterSeconds", DefaultRetryAfterSeconds)

				return false, nil
			}

			if apierrors.IsNotFound(err) {
				continue
			}

			return false, errors.Wrapf(err, "evicting pod %q of node %q", pod.Name, node)
		}

		evicted[podKey(pod)] = true
	}

	remaining, err := client.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + node})
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			d.log.Info("the drain of the node ran out of its window", "node", node, "retryAfterSeconds", DefaultRetryAfterSeconds)

			return false, nil
		}

		return false, errors.Wrapf(err, "listing the pods of node %q", node)
	}

	still := podsNotMoved(remaining.Items, evicted)

	if len(still) > 0 {
		d.log.Info("the pods of the node have not all moved", "node", node, "pods", len(still), "retryAfterSeconds", DefaultRetryAfterSeconds)

		return false, nil
	}

	d.log.Info("the node is drained", "node", node)

	return true, nil
}

func (d *kubeNodeDrainer) Uncordon(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) error {
	client, err := workloadClusterClient(kubeconfig)
	if err != nil {
		return err
	}

	defer client.Close()

	node, err := nodeOfAddresses(ctx, client, addresses)
	if err != nil {
		return err
	}

	if node == "" {
		return nil
	}

	if err := setCordon(ctx, client, node, true); err != nil {
		return err
	}

	d.log.Info("the node is uncordoned", "node", node)

	return nil
}

func (d *kubeNodeDrainer) NotReady(ctx context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress, controlPlane bool) (string, error) {
	client, err := workloadClusterClient(kubeconfig)
	if err != nil {
		return "", err
	}

	defer client.Close()

	name, err := nodeOfAddresses(ctx, client, addresses)
	if err != nil {
		return err.Error(), nil
	}

	if name == "" {
		return "the machine has no node in the workload cluster", nil
	}

	node, err := client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Sprintf("reading node %q of the workload cluster: %s", name, err), nil
	}

	var pods []corev1.Pod

	if controlPlane {
		list, err := client.CoreV1().Pods(metav1.NamespaceSystem).List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + name})
		if err != nil {
			return fmt.Sprintf("listing the pods of node %q: %s", name, err), nil
		}

		pods = list.Items
	}

	return nodeNotReady(*node, pods, controlPlane), nil
}

// nodeNotReady reports why a node is not back in service, or an empty string when it is.
func nodeNotReady(node corev1.Node, pods []corev1.Pod, controlPlane bool) string {
	if !nodeReady(node) {
		return fmt.Sprintf("node %q is not Ready", node.Name)
	}

	if !controlPlane {
		return ""
	}

	for _, static := range controlPlaneStaticPods {
		name := static + "-" + node.Name

		pod, ok := podNamed(pods, name)
		if !ok {
			return fmt.Sprintf("pod %s/%s does not exist", metav1.NamespaceSystem, name)
		}

		if !podReady(pod) {
			return fmt.Sprintf("pod %s/%s is not Ready", metav1.NamespaceSystem, name)
		}
	}

	return ""
}

func nodeReady(node corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}

	return false
}

func podNamed(pods []corev1.Pod, name string) (corev1.Pod, bool) {
	for _, pod := range pods {
		if pod.Name == name {
			return pod, true
		}
	}

	return corev1.Pod{}, false
}

func podReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}

	return false
}

// workloadClusterClient builds the client of the workload cluster from the kubeconfig Cluster API
// keeps for it.
func workloadClusterClient(kubeconfig []byte) (*kubernetes.Client, error) {
	restConfig, err := workloadClusterConfig(kubeconfig)
	if err != nil {
		return nil, err
	}

	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, errors.Wrap(err, "creating the client for the workload cluster")
	}

	return client, nil
}

// nodeOfAddresses returns the name of the workload cluster node the machine addresses belong to, or
// an empty string when no node of the cluster answers to any of them.
func nodeOfAddresses(ctx context.Context, client *kubernetes.Client, addresses []clusterv1.MachineAddress) (string, error) {
	nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", errors.Wrap(err, "listing the nodes of the workload cluster")
	}

	for _, node := range nodes.Items {
		if nodeMatches(node, addresses) {
			return node.Name, nil
		}
	}

	return "", nil
}

// nodeMatches reports whether the addresses a machine reports are the addresses of a node of the
// workload cluster.
func nodeMatches(node corev1.Node, addresses []clusterv1.MachineAddress) bool {
	for _, nodeAddress := range node.Status.Addresses {
		for _, address := range addresses {
			if address.Address == nodeAddress.Address {
				return true
			}
		}
	}

	return false
}

// setCordon marks a node unschedulable, or schedulable again.
func setCordon(ctx context.Context, client *kubernetes.Client, node string, schedulable bool) error {
	patch := []byte(`{"spec":{"unschedulable":` + strconv.FormatBool(!schedulable) + `}}`)

	if _, err := client.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		if schedulable {
			return errors.Wrapf(err, "uncordoning node %q of the workload cluster", node)
		}

		return errors.Wrapf(err, "cordoning node %q of the workload cluster", node)
	}

	return nil
}

// movablePods are the pods of a node a drain has to move: a pod owned by a DaemonSet is not moved.
func movablePods(pods []corev1.Pod) []corev1.Pod {
	move := make([]corev1.Pod, 0, len(pods))

	for _, pod := range pods {
		if podOwnedByDaemonSet(pod) || podIsMirror(pod) {
			continue
		}

		move = append(move, pod)
	}

	return move
}

// drainHasToWait reports whether an eviction that did not move a pod means the drain only has to wait.
func drainHasToWait(err error, drainCtx context.Context) bool {
	return apierrors.IsTooManyRequests(err) || errors.Is(drainCtx.Err(), context.DeadlineExceeded)
}

// podKey names a pod unambiguously across the namespaces of the cluster.
func podKey(pod corev1.Pod) string {
	return pod.Namespace + "/" + pod.Name
}

// podsNotMoved are the movable pods of a node the drain has not moved yet; a pod the drain already evicted is not counted again.
func podsNotMoved(pods []corev1.Pod, evicted map[string]bool) []corev1.Pod {
	remaining := make([]corev1.Pod, 0, len(pods))

	for _, pod := range movablePods(pods) {
		if evicted[podKey(pod)] {
			continue
		}

		remaining = append(remaining, pod)
	}

	return remaining
}

func podOwnedByDaemonSet(pod corev1.Pod) bool {
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == daemonSetKind {
			return true
		}
	}

	return false
}

func podIsMirror(pod corev1.Pod) bool {
	return pod.Annotations[corev1.MirrorPodAnnotationKey] != ""
}

// evict asks the API to remove a pod through its eviction subresource, which honours the
// PodDisruptionBudget of the pod.
func evict(ctx context.Context, client *kubernetes.Client, pod corev1.Pod) error {
	return client.CoreV1().Pods(pod.Namespace).EvictV1(ctx, &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name},
	})
}
