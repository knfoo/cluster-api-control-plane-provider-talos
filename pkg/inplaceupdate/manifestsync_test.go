// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"fmt"
	"testing"

	. "github.com/onsi/gomega"
	"github.com/pkg/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

// recordingSyncer stands in for the ManifestSyncer of pkg/inplaceupdate and records the sync calls.
type recordingSyncer struct {
	calls        int
	kubeconfig   []byte
	manifests    []*unstructured.Unstructured
	talosVersion string
	err          error
}

func (s *recordingSyncer) SyncManifests(_ context.Context, kubeconfig []byte, objects []*unstructured.Unstructured, talosVersion string) error {
	s.calls++
	s.kubeconfig = kubeconfig
	s.manifests = objects
	s.talosVersion = talosVersion

	return s.err
}

// syncReader is a MetadataReader with the ControlPlaneMachineReader and ManifestSyncRecorder
// capabilities and the Machine status addresses the manager hooks need, so a test can hand the
// handler the control plane of a cluster and the kubeconfig secret Cluster API stores for it.
// synced is the Kubernetes version recorded on the control plane.
type syncReader struct {
	machines   []clusterv1.Machine
	addresses  map[string][]clusterv1.MachineAddress
	kubeconfig []byte
	synced     string
}

func (r *syncReader) SyncedManifestsVersion(_ context.Context, _, _ string) (string, error) {
	return r.synced, nil
}

func (r *syncReader) RecordSyncedManifests(_ context.Context, _, _, version string) error {
	r.synced = version

	return nil
}

func (r *syncReader) Cluster(_ context.Context, _, _ string) (*clusterv1.Cluster, error) {
	return nil, nil
}

func (r *syncReader) Secret(_ context.Context, _, name string) (map[string][]byte, error) {
	if name == "test-cluster"+talosConfigSecretName {
		return map[string][]byte{
			talosConfigSecretKey: fakeTalosConfig("test-cluster", "10.0.0.1"),
		}, nil
	}

	if name != "test-cluster-kubeconfig" {
		return nil, nil
	}

	return map[string][]byte{"value": r.kubeconfig}, nil
}

func (r *syncReader) MachineAddresses(_ context.Context, _, name string) ([]clusterv1.MachineAddress, error) {
	if addresses, ok := r.addresses[name]; ok {
		return addresses, nil
	}

	return []clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}}, nil
}

func (r *syncReader) ControlPlaneMachines(_ context.Context, _, _ string) ([]clusterv1.Machine, error) {
	return r.machines, nil
}

// TestUpdateMachineSyncsBootstrapManifestsOnceControlPlaneIsAtTarget covers the stale
// kube-proxy DaemonSet of a workload cluster after an in-place Kubernetes upgrade: the
// Machine being updated reaches the target Kubernetes version, but the bootstrap manifests
// the node rendered for that version are never synced to the cluster. The sync runs once,
// on the control-plane Machine whose peers are already at the target version, and a
// Machine whose peers are not there yet completes without syncing, so the rollout of the
// control plane is never held open by a Machine waiting for a peer that has not been
// triggered yet.
func TestUpdateMachineSyncsBootstrapManifestsOnceControlPlaneIsAtTarget(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	// The peer of the machine being updated still runs the old Kubernetes version.
	applier.nodes = map[string]NodeStatus{"10.0.0.2": controlPlaneNode()}

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines: []clusterv1.Machine{
			machine("control-plane-1", "v1.34.0"),
			machine("control-plane-2", "v1.34.0"),
		},
		addresses: map[string][]clusterv1.MachineAddress{
			"control-plane-2": {{Type: clusterv1.MachineAddressType("InternalIP"), Address: "10.0.0.2"}},
		},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	// Cluster API runs CanUpdateMachine before the first UpdateMachine request.
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		resp := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	}

	g.Expect(componentsAtTarget(applier.node, "v1.34.0")).To(BeTrue())

	// The machine being updated is at the target version, but its control-plane peer
	// still runs the old one: this Machine's update is complete and the sync waits for
	// the peer, which the trigger has not rolled out yet.
	lagging := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, lagging)

	g.Expect(lagging.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(lagging.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(BeZero())

	// The peer reaches the target version, so the kube-proxy manifest of the new version
	// is synced to the workload cluster with the kubeconfig of that cluster.
	peer := newFakeApplier()
	peer.node = controlPlaneNode()

	peerHandler := fakeHandler(peer, reader)
	peerRequest := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-2", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		peerHandler.UpdateMachine(context.Background(), peerRequest, &runtimehooksv1.UpdateMachineResponse{})
	}

	applier.nodes["10.0.0.2"] = peer.node

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1))
	g.Expect(syncer.kubeconfig).To(Equal([]byte("kubeconfig-of-test-cluster")))
	g.Expect(syncer.talosVersion).To(Equal("v1.14.0"))

	containers, found, err := unstructured.NestedSlice(syncer.manifests[0].Object, "spec", "template", "spec", "containers")
	g.Expect(err).To(Succeed())
	g.Expect(found).To(BeTrue())
	g.Expect(containers[0]).To(Equal(map[string]any{"name": "kube-proxy", "image": "registry.k8s.io/kube-proxy:v1.34.0"}))

	// The sync already ran for this cluster and version: a further hook call completes
	// without syncing again.
	again := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, again)

	g.Expect(again.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(again.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1))
}

// TestUpdateMachineKeepsTheUpdateInProgressWhileManifestsReconcile covers a sync whose objects are applied but
// not reconciled in the workload cluster yet. The hook reports the update as in progress and the next call
// syncs again: the apply is idempotent, so the retry only waits.
func TestUpdateMachineKeepsTheUpdateInProgressWhileManifestsReconcile(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()

	syncer := &recordingSyncer{
		err: fmt.Errorf("%w: kube-proxy status is still InProgress", errManifestsNotReconciled),
	}
	reader := &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.34.0")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	inProgress := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, inProgress)

	g.Expect(inProgress.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(inProgress.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(syncer.calls).To(Equal(1))

	// The workload cluster has reconciled the manifests, so the retry completes the update.
	syncer.err = nil

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(2))
}

// TestUpdateMachineSyncsBootstrapManifestsAfterARestart checks that the sync is decided from
// the state of the control plane rather than from anything an earlier hook call remembered.
// A handler created after the upgrade is already underway - Cluster API restarting the
// extension, for example - still syncs the manifests once the last control-plane Machine is
// at the target Kubernetes version.
func TestUpdateMachineSyncsBootstrapManifestsAfterARestart(t *testing.T) {
	g := NewWithT(t)

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines: []clusterv1.Machine{
			machine("control-plane-1", "v1.34.0"),
			machine("control-plane-2", "v1.34.0"),
		},
		addresses: map[string][]clusterv1.MachineAddress{
			"control-plane-2": {{Type: clusterv1.MachineAddressType("InternalIP"), Address: "10.0.0.2"}},
		},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	// The first control-plane Machine is staged and applied component by component.
	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.nodes = map[string]NodeStatus{"10.0.0.2": controlPlaneNode()}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	g.Expect(componentsAtTarget(applier.node, "v1.34.0")).To(BeTrue())

	// The extension restarts: this handler knows neither the CanUpdateMachine call nor any
	// earlier UpdateMachine call.
	restarted := fakeHandler(applier, reader)
	restarted.manifestSyncer = syncer

	// The peer still runs the old Kubernetes version, so this Machine completes without
	// syncing: the sync belongs to the Machine whose peers are already at the target.
	lagging := &runtimehooksv1.UpdateMachineResponse{}
	restarted.UpdateMachine(context.Background(), request, lagging)

	g.Expect(lagging.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(lagging.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(BeZero())

	peer := newFakeApplier()
	peer.node = controlPlaneNode()
	peerHandler := fakeHandler(peer, reader)

	peerRequest := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-2", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		peerHandler.UpdateMachine(context.Background(), peerRequest, &runtimehooksv1.UpdateMachineResponse{})
	}

	applier.nodes["10.0.0.2"] = peer.node

	// Every control-plane Machine is at the target version, so the restarted handler syncs.
	done := &runtimehooksv1.UpdateMachineResponse{}
	restarted.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1))
}

// TestUpdateMachineWaitsForANodeMissingAManifest covers a node that does not hold every manifest of
// its configuration, as after a configuration change while Talos re-creates its extra manifests. The
// hook syncs nothing and records nothing until the node holds them all.
func TestUpdateMachineWaitsForANodeMissingAManifest(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.manifestsError = errors.Wrap(errBootstrapManifestsIncomplete, `manifest "99-kube-vip" is missing`)

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.34.0")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	waiting := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, waiting)

	g.Expect(waiting.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(waiting.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(syncer.calls).To(BeZero())
	g.Expect(reader.synced).To(BeEmpty())

	applier.manifestsError = nil

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1))
	g.Expect(reader.synced).To(Equal("v1.34.0"))
}

// TestUpdateMachineReportsManifestSyncFailure makes a failing sync visible to Cluster API: the update is not
// completed with a stale kube-proxy.
func TestUpdateMachineReportsManifestSyncFailure(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()

	syncer := &recordingSyncer{err: errors.New("the workload cluster is unreachable")}
	reader := &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.34.0")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("the workload cluster is unreachable"))
}

// TestUpdateMachineCompletesWhileTheRestOfTheControlPlaneIsStillAtTheOldVersion covers the
// rollout rule of the trigger: it rolls in-place updates out one Machine at a time and
// waits for the Machine that is in progress before triggering the next one. A control-plane
// Machine whose own components are at the target version but whose peer is still at the old
// one must complete, not stay in progress, because holding it open would stop the peer from
// ever being triggered and the control plane would never reach the version the manifests are
// synced for.
func TestUpdateMachineCompletesWhileTheRestOfTheControlPlaneIsStillAtTheOldVersion(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.nodes = map[string]NodeStatus{"10.0.0.2": controlPlaneNode()}

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines: []clusterv1.Machine{
			machine("control-plane-1", "v1.34.0"),
			machine("control-plane-2", "v1.34.0"),
		},
		addresses: map[string][]clusterv1.MachineAddress{
			"control-plane-2": {{Type: clusterv1.MachineAddressType("InternalIP"), Address: "10.0.0.2"}},
		},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(BeZero())
}

// TestSupportsSSAManifestSync checks the version gate: Talos v1.13 and newer sync manifests with a
// server-side-apply inventory, Talos v1.12 uses the legacy sync.
func TestSupportsSSAManifestSync(t *testing.T) {
	g := NewWithT(t)

	g.Expect(supportsSSAManifestSync("")).To(BeTrue(), "an empty TalosVersion means the latest release")
	g.Expect(supportsSSAManifestSync("v1.14.0")).To(BeTrue())
	g.Expect(supportsSSAManifestSync("v1.13.0")).To(BeTrue())
	g.Expect(supportsSSAManifestSync("v1.12.1")).To(BeFalse())
	g.Expect(supportsSSAManifestSync("v1.11.0")).To(BeFalse())
}

// unreachablePeerApplier is the fake node of a control-plane Machine whose Talos API does
// not answer, so the Kubernetes version of that peer cannot be read.
type unreachablePeerApplier struct {
	*fakeApplier
	unreachable map[string]bool
}

func (a *unreachablePeerApplier) NodeStatus(ctx context.Context, endpoint string) (NodeStatus, error) {
	if a.unreachable[endpoint] {
		return NodeStatus{}, errors.Errorf("the Talos API of %q did not answer", endpoint)
	}

	return a.fakeApplier.NodeStatus(ctx, endpoint)
}

// TestUpdateMachineKeepsTheUpdateInProgressWhenAPeerCannotBeRead checks that a peer whose node status cannot
// be read does not skip the bootstrap manifest sync: the Machine stays in progress while the kube-proxy is not
// synced. Once the peer answers, the sync runs.
func TestUpdateMachineKeepsTheUpdateInProgressWhenAPeerCannotBeRead(t *testing.T) {
	g := NewWithT(t)

	applier := &unreachablePeerApplier{fakeApplier: newFakeApplier(), unreachable: map[string]bool{"10.0.0.2": true}}
	applier.node = controlPlaneNode()

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines: []clusterv1.Machine{
			machine("control-plane-1", "v1.34.0"),
			machine("control-plane-2", "v1.34.0"),
		},
		addresses: map[string][]clusterv1.MachineAddress{
			"control-plane-2": {{Type: clusterv1.MachineAddressType("InternalIP"), Address: "10.0.0.2"}},
		},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"),
		&runtimehooksv1.CanUpdateMachineResponse{},
	)

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.34.0"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	g.Expect(componentsAtTarget(applier.node, "v1.34.0")).To(BeTrue())

	unreadable := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, unreadable)

	g.Expect(unreadable.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(unreadable.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "a peer that cannot be read keeps the update in progress instead of skipping the sync")
	g.Expect(syncer.calls).To(BeZero())

	// The peer answers and is at the target version, so the retry syncs the manifests.
	applier.unreachable["10.0.0.2"] = false

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1))
}

func TestWorkloadClusterConfigRaisesTheClientRateLimit(t *testing.T) {
	g := NewWithT(t)

	config, err := workloadClusterConfig([]byte(`apiVersion: v1
kind: Config
clusters:
- name: workload
  cluster:
    server: https://10.0.0.1:6443
users:
- name: admin
  user:
    token: secret
contexts:
- name: admin@workload
  context:
    cluster: workload
    user: admin
current-context: admin@workload
`))
	g.Expect(err).NotTo(HaveOccurred())

	// The sync of about 90 bootstrap objects must fit the 10s hook deadline.
	g.Expect(config.QPS).To(BeNumerically(">=", 50))
	g.Expect(config.Burst).To(BeNumerically(">=", 100))
}
