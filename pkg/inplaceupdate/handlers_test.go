// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	talosconfig "github.com/siderolabs/talos/pkg/machinery/client/config"
	machineruntime "github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	"sigs.k8s.io/cluster-api/util/secret"
)

// fakeHandler builds a handler around a fake node. The metadata reader stands in for the
// management cluster objects the manager's hooks need: Machine status addresses, the cluster
// Talos secrets bundle and the cluster talosconfig secret. The manifest syncer is left nil so
// fake handlers do not try to reach a workload cluster unless a test installs its own.
func fakeHandler(applier Applier, metadata MetadataReader) *Handler {
	handler := newHandler(metadata, logr.Discard(), 0, func(_ string, _ *talosconfig.Config) Applier {
		return applier
	}, everyAddressIsAnEndpoint)
	handler.manifestSyncer = nil
	handler.nodeDrainer = &fakeDrainer{drained: true}

	return handler
}

// fakeTalosConfig is a syntactically valid talosconfig the hooks decode from the Secret the
// bootstrap provider would have written for a cluster.
func fakeTalosConfig(clusterName string, endpoints ...string) []byte {
	config := &talosconfig.Config{
		Context: clusterName,
		Contexts: map[string]*talosconfig.Context{
			clusterName: {
				Endpoints: endpoints,
			},
		},
	}

	data, err := config.Bytes()
	if err != nil {
		panic(err)
	}

	return data
}

// fakeApplier stands in for a Talos node. It reports a reboot requirement when the machine
// configuration names an installer the node does not run, and it reads the Kubernetes component
// images out of the configuration it was given, the way a node reports them through its
// COSI resources.
type fakeApplier struct {
	applied      map[string]string
	endpoints    []string
	alwaysReboot bool
	dryRunRuns   int
	applyRuns    int
	node         NodeStatus
	// dryRunConfigs records the machine configuration each DryRun was asked about, so a test can
	// check which configuration a hook planned for a node.
	dryRunConfigs []string
	// immediateRefusal makes the node answer the ApplyConfiguration request the way Talos
	// before v1.14 does: the request fails with gRPC status InvalidArgument and the message
	// "this config change can't be applied in immediate mode". The fake reports it through the
	// same classification the Talos applier uses, so the hook sees what the node answered.
	immediateRefusal bool
	// nodes lets a test give a node of its own to each Talos endpoint, so the control
	// plane peers a manifest sync has to wait for can lag behind the machine being
	// updated.
	nodes map[string]NodeStatus
	// coreDNS is the CoreDNS image Talos renders next to kube-proxy in the bootstrap
	// manifests, so a test can watch the order in which a sync applies the manifests. An
	// empty coreDNS means the node renders no CoreDNS manifest.
	coreDNS string
	// image is the Talos version and the Image Factory schematic the fake node reports running.
	image TalosImage
	// imageError makes the fake node fail to report its Talos image, the way a node that does not
	// answer the Talos API does.
	imageError error
	// imageErrors does the same for the node at one Talos endpoint only.
	imageErrors map[string]error
	// stage is the stage of the boot process the fake node reports, which the machine status of a
	// node installing a Talos upgrade names.
	stage machineruntime.MachineStage
	// upgrades and reboots record the upgrade and reboot calls the hooks made on the node.
	upgrades []string
	reboots  int
	// pulls records the installer the hook asked the node to pull before installing it.
	pulls []string
	// pullError stands in for a node that cannot pull the installer its machine configuration names.
	pullError error
	// installed is the installer the node is writing to its install partition, which it runs only
	// after it booted again.
	installed string
	// upgradeError stands in for a node that reports the install of its install partition failed.
	upgradeError error
	// stateError makes the fake node fail to report its machine state, the way a node that does not
	// answer the Talos API while it is booting does.
	stateError error
	// nodeStatusError makes the fake node fail to report its Kubernetes components.
	nodeStatusError error
	// etcdErrors makes the etcd member of the node at an endpoint report it is not healthy.
	etcdErrors map[string]error
	// upgradeGate, when set, holds every Upgrade until the test closes it, the way a node pulling a
	// large installer does for longer than one hook request.
	upgradeGate chan struct{}
	// manifestsError makes the fake node fail to report its bootstrap manifests.
	manifestsError error
}

func newFakeApplier() *fakeApplier {
	return &fakeApplier{applied: map[string]string{}}
}

// controlPlaneNode runs the control-plane components of Kubernetes 1.33.1, with the
// kubelet image suffix the bootstrap provider gives it.
func controlPlaneNode() NodeStatus {
	return NodeStatus{
		APIServer:         "registry.k8s.io/kube-apiserver:v1.33.1",
		ControllerManager: "registry.k8s.io/kube-controller-manager:v1.33.1",
		Scheduler:         "registry.k8s.io/kube-scheduler:v1.33.1",
		Proxy:             "registry.k8s.io/kube-proxy:v1.33.1",
		Kubelet:           "ghcr.io/siderolabs/kubelet:v1.33.1-fat",
	}
}

func (f *fakeApplier) status(endpoint string, config []byte) ApplyStatus {
	if f.applied[endpoint] == string(config) {
		return ApplyStatus{NoChanges: true, Details: "the node already runs this configuration"}
	}

	// Talos installs a machine install image it does not run only when the node boots again.
	reference, err := installerImage(config)
	if err == nil && reference != "" && !nodeRunsInstaller(f.image, reference) {
		return ApplyStatus{RebootRequired: true, Details: "the machine configuration requires a reboot"}
	}

	if f.alwaysReboot {
		return ApplyStatus{RebootRequired: true, Details: "the machine configuration requires a reboot"}
	}

	return ApplyStatus{Details: "the node accepts the configuration with mode NO_REBOOT"}
}

func (f *fakeApplier) NodeStatus(_ context.Context, endpoint string) (NodeStatus, error) {
	f.endpoints = append(f.endpoints, endpoint)

	if f.nodeStatusError != nil {
		return NodeStatus{}, f.nodeStatusError
	}

	if node, ok := f.nodes[endpoint]; ok {
		return node, nil
	}

	return f.node, nil
}

func (f *fakeApplier) TalosImage(_ context.Context, endpoint string) (TalosImage, error) {
	if f.imageError != nil {
		return TalosImage{}, f.imageError
	}

	if err := f.imageErrors[endpoint]; err != nil {
		return TalosImage{}, err
	}

	return f.image, nil
}

func (f *fakeApplier) MachineState(_ context.Context, _ string) (MachineState, error) {
	if f.stateError != nil {
		return MachineState{}, f.stateError
	}

	return MachineState{Image: f.image, Stage: f.stage}, nil
}

// Upgrade stands in for the LifecycleService upgrade of a node: the node pulls the installer into
// the containerd instance it installs from, writes it to its install partition, and keeps running,
// because the install itself does not boot the image it wrote.
func (f *fakeApplier) Upgrade(_ context.Context, _ string, image string) error {
	if f.upgradeGate != nil {
		<-f.upgradeGate
	}

	f.pulls = append(f.pulls, image)

	if f.pullError != nil {
		return fmt.Errorf("pulling the Talos installer %q on node %q: %w", image, "10.0.0.1", f.pullError)
	}

	f.upgrades = append(f.upgrades, image)

	if f.upgradeError != nil {
		return fmt.Errorf("installing the Talos image %q on node %q: %w", image, "10.0.0.1", f.upgradeError)
	}

	f.installed = image
	f.stage = machineruntime.MachineStageRunning

	return nil
}

func (f *fakeApplier) Reboot(_ context.Context, _ string) error {
	f.reboots++
	f.stage = machineruntime.MachineStageRebooting

	return nil
}

func (f *fakeApplier) EtcdHealthy(_ context.Context, endpoint string) error {
	return f.etcdErrors[endpoint]
}

// bootNode lets a test boot the fake node into the image it installed.
func (f *fakeApplier) bootNode() {
	if f.installed != "" {
		f.image = talosImageOfInstaller(f.installed)
	}

	f.stage = machineruntime.MachineStageRunning
}

// finishInstalls waits until the installs the handler runs outside its hook requests ended.
func finishInstalls(handler *Handler) {
	handler.installsMu.Lock()

	jobs := make([]*installJob, 0, len(handler.installs))
	for _, job := range handler.installs {
		jobs = append(jobs, job)
	}

	handler.installsMu.Unlock()

	for _, job := range jobs {
		<-job.done
	}
}

// talosImageOfInstaller is the image a node runs after it installed an installer.
func talosImageOfInstaller(reference string) TalosImage {
	parsed := parseInstaller(reference)

	return TalosImage{Version: parsed.Version, Schematic: parsed.Schematic}
}

// fakeDrainer stands in for the drainer of the workload cluster nodes: it records the drain and
// uncordon calls the hooks made, and reports whether the node it was asked about is drained and
// back in service.
type fakeDrainer struct {
	drained      bool
	drainError   error
	uncordonErr  error
	notReady     string
	drainRuns    int
	uncordonRuns int
	readyChecks  []bool
	kubeconfigs  [][]byte
	addresses    []clusterv1.MachineAddress
}

func (d *fakeDrainer) Drain(_ context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) (bool, error) {
	d.drainRuns++
	d.kubeconfigs = append(d.kubeconfigs, kubeconfig)
	d.addresses = addresses

	if d.drainError != nil {
		return false, d.drainError
	}

	return d.drained, nil
}

func (d *fakeDrainer) Uncordon(_ context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress) error {
	d.uncordonRuns++
	d.kubeconfigs = append(d.kubeconfigs, kubeconfig)
	d.addresses = addresses

	return d.uncordonErr
}

func (d *fakeDrainer) NotReady(_ context.Context, kubeconfig []byte, addresses []clusterv1.MachineAddress, controlPlane bool) (string, error) {
	d.readyChecks = append(d.readyChecks, controlPlane)
	d.kubeconfigs = append(d.kubeconfigs, kubeconfig)
	d.addresses = addresses

	return d.notReady, nil
}

// withKubeconfig adds the workload cluster kubeconfig the drainer reads to the fake cluster objects.
func (f *fakeMetadata) withKubeconfig() *fakeMetadata {
	f.secrets[secret.Name("test-cluster", secret.Kubeconfig)] = map[string][]byte{secret.KubeconfigDataName: []byte("kubeconfig-of-test-cluster")}

	return f
}

// BootstrapManifests stands in for GetBootstrapManifests on a real node: the kube-proxy
// DaemonSet Talos renders from the node's BootstrapManifestsConfig, carrying the image the
// node reports.
func (f *fakeApplier) BootstrapManifests(_ context.Context, endpoint string) ([]*unstructured.Unstructured, error) {
	if f.manifestsError != nil {
		return nil, f.manifestsError
	}

	node := f.node

	if status, ok := f.nodes[endpoint]; ok {
		node = status
	}

	if node.Proxy == "" {
		return nil, nil
	}

	manifests := []*unstructured.Unstructured{
		{
			Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "DaemonSet",
				"metadata": map[string]any{
					"name":      "kube-proxy",
					"namespace": "kube-system",
				},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{
								map[string]any{"name": "kube-proxy", "image": node.Proxy},
							},
						},
					},
				},
			},
		},
	}

	if f.coreDNS != "" {
		manifests = append(manifests, &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": map[string]any{
					"name":      "coredns",
					"namespace": "kube-system",
				},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{
								map[string]any{"name": "coredns", "image": f.coreDNS},
							},
						},
					},
				},
			},
		})
	}

	return manifests, nil
}

func (f *fakeApplier) DryRun(_ context.Context, endpoint string, config []byte) (ApplyStatus, error) {
	f.dryRunRuns++
	f.endpoints = append(f.endpoints, endpoint)
	f.dryRunConfigs = append(f.dryRunConfigs, string(config))

	if f.immediateRefusal {
		refusal := grpcstatus.Error(grpccodes.InvalidArgument, "this config change can't be applied in immediate mode")

		if apply, ok := applyStatusFromError(refusal); ok {
			return apply, nil
		}

		return ApplyStatus{}, refusal
	}

	return f.status(endpoint, config), nil
}

func (f *fakeApplier) Apply(_ context.Context, endpoint string, config []byte) error {
	f.applyRuns++
	f.endpoints = append(f.endpoints, endpoint)
	f.applied[endpoint] = string(config)
	f.node = nodeStatusFromConfig(config)

	return nil
}

// nodeStatusFromConfig reads the Kubernetes component images of a machine configuration,
// both of the v1alpha1 form (cluster/apiServer/image, machine/kubelet/image) and of the
// documents a generated configuration carries (KubeAPIServerConfig and friends).
func nodeStatusFromConfig(data []byte) NodeStatus {
	status := NodeStatus{}

	docs, err := documents(data)
	if err != nil {
		return status
	}

	for _, doc := range docs {
		for _, document := range []struct {
			kind  string
			image *string
		}{
			{kind: "KubeAPIServerConfig", image: &status.APIServer},
			{kind: "KubeControllerManagerConfig", image: &status.ControllerManager},
			{kind: "KubeSchedulerConfig", image: &status.Scheduler},
			{kind: "KubeProxyConfig", image: &status.Proxy},
			{kind: "KubeletConfig", image: &status.Kubelet},
		} {
			if doc["kind"] == document.kind {
				if image, ok := doc["image"].(string); ok && image != "" {
					*document.image = image
				}
			}
		}

		if cluster, ok := doc["cluster"].(map[string]any); ok {
			setComponentImage(&status.APIServer, componentImageOf(cluster, "apiServer"))
			setComponentImage(&status.ControllerManager, componentImageOf(cluster, "controllerManager"))
			setComponentImage(&status.Scheduler, componentImageOf(cluster, "scheduler"))
			setComponentImage(&status.Proxy, componentImageOf(cluster, "proxy"))
		}

		if machine, ok := doc["machine"].(map[string]any); ok {
			setComponentImage(&status.Kubelet, componentImageOf(machine, "kubelet"))
		}
	}

	return status
}

func componentImageOf(document map[string]any, key string) string {
	value, ok := document[key].(map[string]any)
	if !ok {
		return ""
	}

	image, ok := value["image"].(string)
	if !ok {
		return ""
	}

	return image
}

func setComponentImage(target *string, image string) {
	if image != "" {
		*target = image
	}
}

const baseConfig = `version: v1alpha1
machine:
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: original
cluster:
  token: bootstrap-token
`

const changedConfig = `version: v1alpha1
machine:
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: updated
    - path: /var/inplace/second
      content: added
cluster:
  token: bootstrap-token
`

// rebootConfig changes the machine install image, which Talos cannot apply without a
// reboot.
const rebootConfig = `version: v1alpha1
machine:
  install:
    image: ghcr.io/siderolabs/talos:v1.14.6
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: updated
cluster:
  token: bootstrap-token
`

// volumeConfig is a machine configuration with an extension document besides the v1alpha1 one:
// a generated machine configuration carries the machine and cluster settings in the v1alpha1
// document and one document per volume, link or Kubernetes component configuration after it.
const volumeConfig = baseConfig + `---
apiVersion: v1alpha1
kind: VolumeConfig
name: nvme
provisioning:
  local:
    path: /dev/disk/by-label/system
`

// changedVolumeConfig changes only that extension document.
const changedVolumeConfig = baseConfig + `---
apiVersion: v1alpha1
kind: VolumeConfig
name: nvme
provisioning:
  local:
    path: /dev/disk/by-label/data
`

// clusterTokenConfig changes the cluster token, which Talos only applies after a reboot.
const clusterTokenConfig = `version: v1alpha1
machine:
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: original
cluster:
  token: new-bootstrap-token
`

// installerConfig is baseConfig with an Image Factory installer as the machine install image.
func installerConfig(schematic, version string) string {
	return `version: v1alpha1
machine:
  install:
    image: factory.talos.dev/installer/` + schematic + `:` + version + `
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: original
cluster:
  token: bootstrap-token
`
}

// unattendedInstallerConfig is baseConfig with the Image Factory installer named the way Talos 1.14
// also names it: in an UnattendedInstallConfig document instead of a machine install block.
func unattendedInstallerConfig(schematic, version string, wipe bool) string {
	return baseConfig + `---
apiVersion: v1alpha1
kind: UnattendedInstallConfig
installer:
  image: factory.talos.dev/installer/` + schematic + `:` + version + `
provisioning:
  diskSelector:
    match: disk.transport == "nvme"
  wipe: ` + fmt.Sprint(wipe) + `
`
}

// installDiskConfig changes the machine install image and the disk Talos installs it to.
const installDiskConfig = `version: v1alpha1
machine:
  install:
    image: factory.talos.dev/installer/aaaaaaaa:v1.14.4
    disk: /dev/sda
  network:
    hostname: control-plane-1
  files:
    - path: /var/inplace/first
      content: original
cluster:
  token: bootstrap-token
`

func talosConfigRaw(name string, spec map[string]any) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "bootstrap.cluster.x-k8s.io/v1alpha3",
		"kind":       "TalosConfig",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

func talosConfig(name, data string) runtime.RawExtension {
	return talosConfigRaw(name, map[string]any{
		"talosVersion": "v1.14.0",
		"data":         data,
	})
}

// generateTypeConfig is a TalosConfig created with generateType, which carries no
// machine configuration data.
func generateTypeConfig(name string) runtime.RawExtension {
	return talosConfigRaw(name, map[string]any{
		"talosVersion": "v1.14.0",
		"generateType": "controlplane",
	})
}

func machine(name, version string) clusterv1.Machine {
	return clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: clusterv1.MachineSpec{
			ClusterName:       "test-cluster",
			Version:           version,
			ProviderID:        "talos://10.0.0.1",
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TalosInfraMachine", Name: "infra-machine"},
		},
	}
}

func infraMachine(image string) runtime.RawExtension {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": "infrastructure.cluster.x-k8s.io/v1beta2",
		"kind":       "TalosInfraMachine",
		"metadata":   map[string]any{"name": "infra-machine"},
		"spec":       map[string]any{"image": image},
	})
	if err != nil {
		panic(err)
	}

	return runtime.RawExtension{Raw: raw}
}

func canUpdateRequest(current, desired runtime.RawExtension, infraImage string, currentVersion, desiredVersion string) *runtimehooksv1.CanUpdateMachineRequest {
	return &runtimehooksv1.CanUpdateMachineRequest{
		Current: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", currentVersion),
			InfrastructureMachine: infraMachine(infraImage),
			BootstrapConfig:       current,
		},
		Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", desiredVersion),
			InfrastructureMachine: infraMachine(infraImage),
			BootstrapConfig:       desired,
		},
	}
}

// expectHookFailure checks a hook that failed: Cluster API retries it, while a refusal would roll the Machine out.
func expectHookFailure(g *GomegaWithT, resp *runtimehooksv1.CanUpdateMachineResponse, applier *fakeApplier) {
	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
	g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
	g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(BeZero())
}

func expectNoInPlaceUpdate(g *GomegaWithT, resp *runtimehooksv1.CanUpdateMachineResponse, applier *fakeApplier) {
	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
	g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
	g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(BeZero())
}

// TestCanUpdateMachinePatch checks the patch computed from a machine configuration
// diff.
func TestCanUpdateMachinePatch(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())

	ops := []jsonPatchOp{}
	g.Expect(json.Unmarshal(resp.BootstrapConfigPatch.Patch, &ops)).To(Succeed())
	g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/data", Value: changedConfig}))
	g.Expect(applier.dryRunRuns).To(Equal(1))
	g.Expect(applier.applyRuns).To(BeZero())
}

// TestCanUpdateMachineConfigPatches checks that the RFC 6902 patches of a TalosConfig
// are applied before the machine configuration is diffed.
func TestCanUpdateMachineConfigPatches(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	desired := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":  "v1.14.0",
		"data":          baseConfig,
		"configPatches": []map[string]any{{"op": "replace", "path": "/machine/files/0/content", "value": "patched"}},
	})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(talosConfig("talosconfig-1", baseConfig), desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
}

// TestCanUpdateMachineNoPatchForRebootRequired checks that a change Talos cannot apply
// without a reboot gets no patch, so Cluster API rolls the machine out.
func TestCanUpdateMachineNoPatchForRebootRequired(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.15.0"}
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", rebootConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	expectNoInPlaceUpdate(g, resp, applier)
}

// TestCanUpdateMachineNoPatchWhenDryRunNeedsReboot checks the second half of the
// owner's condition: the node decides, through the DryRun.
func TestCanUpdateMachineNoPatchWhenDryRunNeedsReboot(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.alwaysReboot = true
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
}

// TestCanUpdateMachineRollsOutOnImmediateModeRefusal checks the hook's answer to Talos before
// v1.14, which does not report a mode for a change it cannot apply without booting the node but
// fails the ApplyConfiguration request with gRPC status InvalidArgument. The refusal is a reboot
// requirement, so the hook gives a rollout reason and Success rather than a hook failure: Cluster
// API rolls the machine out and the control plane controller does not retry the hook on every
// reconcile without the machine ever being updated or rolled out.
func TestCanUpdateMachineRollsOutOnImmediateModeRefusal(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.immediateRefusal = true
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.Message).To(BeEmpty())
	g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
	g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
	g.Expect(applier.applyRuns).To(BeZero())

	reason, err := handler.dryRunReason(context.Background(), applier, "10.0.0.5", []byte(changedConfig))
	g.Expect(err).To(BeNil())
	g.Expect(reason).To(ContainSubstring("reboot"))
	g.Expect(reason).To(ContainSubstring("this config change can't be applied in immediate mode"))
}

// TestCanUpdateMachineNoPatchForRolloutChanges checks the changes the owner keeps as
// rollouts: Talos version and infrastructure changes. A Kubernetes version change is not in
// this list since the owner's amendment of 2026-11-15: an adjacent Kubernetes version
// change of a control-plane Machine is updated in place (see
// TestCanUpdateMachineInPlaceKubernetesVersion), a non-adjacent one still rolls out (see
// TestCanUpdateMachineRolloutForNonAdjacentKubernetesVersion).
func TestCanUpdateMachineNoPatchForRolloutChanges(t *testing.T) {
	g := NewWithT(t)

	tests := []struct {
		name    string
		request *runtimehooksv1.CanUpdateMachineRequest
	}{
		{
			name: "Talos version change",
			request: canUpdateRequest(
				talosConfig("talosconfig-1", baseConfig),
				talosConfigRaw("talosconfig-1", map[string]any{"talosVersion": "v1.15.0", "data": changedConfig}),
				"talos-image",
				"v1.33.1",
				"v1.33.1",
			),
		},
		{
			name: "infrastructure change",
			request: &runtimehooksv1.CanUpdateMachineRequest{
				Current: runtimehooksv1.CanUpdateMachineRequestObjects{
					Machine:               machine("control-plane-1", "v1.33.1"),
					InfrastructureMachine: infraMachine("talos-image"),
					BootstrapConfig:       talosConfig("talosconfig-1", baseConfig),
				},
				Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
					Machine:               machine("control-plane-1", "v1.33.1"),
					InfrastructureMachine: infraMachine("different-image"),
					BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
				},
			},
		},
		{
			name: "identical machine configuration",
			request: canUpdateRequest(
				talosConfig("talosconfig-1", baseConfig),
				talosConfig("talosconfig-1", baseConfig),
				"talos-image",
				"v1.33.1",
				"v1.33.1",
			),
		},
		{
			name: "generateType TalosConfig on both sides",
			request: canUpdateRequest(
				generateTypeConfig("talosconfig-1"),
				generateTypeConfig("talosconfig-1"),
				"talos-image",
				"v1.33.1",
				"v1.33.1",
			),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			handler := fakeHandler(applier, clusterMetadata())

			resp := &runtimehooksv1.CanUpdateMachineResponse{}
			handler.CanUpdateMachine(context.Background(), test.request, resp)

			expectNoInPlaceUpdate(g, resp, applier)
		})
	}
}

// TestCanUpdateMachineInPlaceKubernetesVersion checks the owner's amendment of 2026-11-15:
// an adjacent Kubernetes version change of a control-plane Machine is handled in place. The
// response carries the patch for Machine spec.version, together with the TalosConfig patch
// the machine configuration diff produces, and the node is DryRun once.
func TestCanUpdateMachineInPlaceKubernetesVersion(t *testing.T) {
	g := NewWithT(t)

	tests := []struct {
		name             string
		current          runtime.RawExtension
		desired          runtime.RawExtension
		wantsConfigPatch bool
	}{
		{
			name:             "with TalosConfig changes",
			current:          talosConfig("talosconfig-1", baseConfig),
			desired:          talosConfig("talosconfig-1", changedConfig),
			wantsConfigPatch: true,
		},
		{
			name:             "the Kubernetes version alone",
			current:          talosConfig("talosconfig-1", baseConfig),
			desired:          talosConfig("talosconfig-1", baseConfig),
			wantsConfigPatch: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			applier.node = controlPlaneNode()
			handler := fakeHandler(applier, clusterMetadata())

			resp := &runtimehooksv1.CanUpdateMachineResponse{}
			handler.CanUpdateMachine(context.Background(), canUpdateRequest(test.current, test.desired, "talos-image", "v1.33.1", "v1.34.0"), resp)

			g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(resp.MachinePatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))

			ops := []jsonPatchOp{}
			g.Expect(json.Unmarshal(resp.MachinePatch.Patch, &ops)).To(Succeed())
			g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/version", Value: "v1.34.0"}))

			if test.wantsConfigPatch {
				g.Expect(resp.BootstrapConfigPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
				g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
			} else {
				g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
			}

			g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())
			g.Expect(applier.dryRunRuns).To(Equal(1))
			g.Expect(applier.applyRuns).To(BeZero())
		})
	}
}

// TestCanUpdateMachineInPlaceForKubernetesPatchVersion checks that a newer patch release of the
// Kubernetes version a control-plane Machine runs is handled in place like the next minor version:
// the Machine is patched with the new version and the node DryRuns the staged machine configuration.
// A patch downgrade, a jump of more than one minor version and a major version still roll out.
func TestCanUpdateMachineInPlaceForKubernetesPatchVersion(t *testing.T) {
	g := NewWithT(t)

	tests := []struct {
		name    string
		current string
		desired string
		accepts bool
	}{
		{name: "a newer patch of the same minor version", current: "v1.37.2", desired: "v1.37.3", accepts: true},
		{name: "the next minor version with a patch", current: "v1.36.6", desired: "v1.37.2", accepts: true},
		{name: "a patch downgrade", current: "v1.37.3", desired: "v1.37.2", accepts: false},
		{name: "two minor versions", current: "v1.35.1", desired: "v1.37.0", accepts: false},
		{name: "a major version", current: "v1.37.2", desired: "v2.0.0", accepts: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			applier.node = controlPlaneNode()
			handler := fakeHandler(applier, clusterMetadata())

			resp := &runtimehooksv1.CanUpdateMachineResponse{}
			handler.CanUpdateMachine(context.Background(),
				canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", baseConfig), "talos-image", test.current, test.desired),
				resp,
			)

			if !test.accepts {
				expectNoInPlaceUpdate(g, resp, applier)

				return
			}

			g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(resp.MachinePatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))

			ops := []jsonPatchOp{}
			g.Expect(json.Unmarshal(resp.MachinePatch.Patch, &ops)).To(Succeed())
			g.Expect(ops).To(ContainElement(jsonPatchOp{Op: "replace", Path: "/spec/version", Value: test.desired}))

			g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty())
			g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())
			g.Expect(applier.dryRunRuns).To(Equal(1))
			g.Expect(applier.applyRuns).To(BeZero())

			g.Expect(firstComponentNotAtTarget(applier.node, test.desired)).To(Equal("kube-apiserver"), "the node does not start the Kubernetes update at kube-apiserver")
			g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring("kube-apiserver:"+test.desired), "the staged machine configuration does not move kube-apiserver to %s", test.desired)
		})
	}
}

// TestCanUpdateMachineRolloutForNonAdjacentKubernetesVersion checks that Talos, which supports the
// Kubernetes versions around the one it ships, rolls out a jump of more than one minor version, a
// downgrade, a major version and an unparsable version.
func TestCanUpdateMachineRolloutForNonAdjacentKubernetesVersion(t *testing.T) {
	g := NewWithT(t)

	tests := []struct {
		name    string
		current string
		desired string
	}{
		{name: "two minor versions", current: "v1.33.1", desired: "v1.35.0"},
		{name: "a patch downgrade", current: "v1.33.2", desired: "v1.33.1"},
		{name: "a downgrade", current: "v1.34.0", desired: "v1.33.1"},
		{name: "a major version", current: "v1.33.1", desired: "v2.0.0"},
		{name: "an unparsable version", current: "v1.33.1", desired: "not-a-version"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			applier := newFakeApplier()
			applier.node = controlPlaneNode()
			handler := fakeHandler(applier, clusterMetadata())

			resp := &runtimehooksv1.CanUpdateMachineResponse{}
			handler.CanUpdateMachine(context.Background(),
				canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", test.current, test.desired),
				resp,
			)

			expectNoInPlaceUpdate(g, resp, applier)
		})
	}
}

// TestUpdateMachineKubernetesVersionStages checks that UpdateMachine moves the control-plane
// components in the order talosctl upgrade-k8s uses - kube-apiserver, kube-controller-manager,
// kube-scheduler, kube-proxy, kubelet - for the next minor version and for a newer patch release
// of the same minor, and reports progress until the node runs every component at the target.
func TestUpdateMachineKubernetesVersionStages(t *testing.T) {
	g := NewWithT(t)

	for _, target := range []string{"v1.34.0", "v1.33.2"} {
		applier := newFakeApplier()
		applier.node = controlPlaneNode()
		handler := fakeHandler(applier, clusterMetadata())

		request := &runtimehooksv1.UpdateMachineRequest{
			Desired: runtimehooksv1.UpdateMachineRequestObjects{
				Machine:               machine("control-plane-1", target),
				InfrastructureMachine: infraMachine("talos-image"),
				BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
			},
		}

		for index, component := range kubernetesComponents {
			resp := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, resp)

			g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))

			g.Expect(componentAtTarget(component.image(applier.node), target)).To(BeTrue(), "machine configuration did not advance %s to %s", component.name, target)

			if index+1 < len(kubernetesComponents) {
				next := kubernetesComponents[index+1]

				g.Expect(componentAtTarget(next.image(applier.node), target)).To(BeFalse(), "%s was upgraded before %s", next.name, component.name)
			}
		}

		g.Expect(applier.applyRuns).To(Equal(len(kubernetesComponents)))

		done := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, done)

		g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(done.RetryAfterSeconds).To(BeZero())
		g.Expect(componentsAtTarget(applier.node, target)).To(BeTrue())

		applied := applier.applied["10.0.0.1"]
		for _, component := range kubernetesComponents {
			g.Expect(applied).To(ContainSubstring(component.name+":"+target), "the applied machine configuration does not run %s at %s", component.name, target)
		}
	}
}

// machineWithUpdatingCondition is a Machine the Machine controller marks as being updated in
// place. message is the last thing Cluster API wrote into the condition: the progress report of
// the hook while the update runs, or the message it replaces it with after a hook call failed.
// The manifest sync decides from the kube-proxy DaemonSet of the workload cluster instead, which
// is what TestUpdateMachineSyncsAgainAfterAFailedHookCall checks.
func machineWithUpdatingCondition(name, version, message string) clusterv1.Machine {
	machine := machine(name, version)
	machine.Status = clusterv1.MachineStatus{
		Conditions: []metav1.Condition{
			{
				Type:               clusterv1.MachineUpdatingCondition,
				Status:             metav1.ConditionTrue,
				Reason:             clusterv1.MachineInPlaceUpdatingReason,
				Message:            message,
				LastTransitionTime: metav1.Now(),
			},
		},
	}

	return machine
}

// TestUpdateMachineConfigOnlyDoesNotSyncBootstrapManifests checks that a machine configuration
// change at the same Kubernetes version does not sync the bootstrap manifests, even when the
// hook is called again and the node already has the configuration applied.
func TestUpdateMachineConfigOnlyDoesNotSyncBootstrapManifests(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()

	// The manifests of the Machine's Kubernetes version were synced already, so none has to be
	// synced again.
	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.33.1")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
		synced:     "v1.33.1",
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(syncer.calls).To(BeZero())

	applied := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, applied)

	g.Expect(applied.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applied.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(BeZero())
	g.Expect(applier.applyRuns).To(Equal(1))
}

// TestUpdateMachineSyncsBootstrapManifestsForAKubernetesVersionChange checks that an update that
// changes the Kubernetes version of a control-plane Machine syncs the bootstrap manifests to the
// workload cluster once the node's components reached the target version, and that the Machine is
// reported done only after the synced manifests reconciled.
func TestUpdateMachineSyncsBootstrapManifestsForAKubernetesVersionChange(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()

	syncer := &recordingSyncer{err: errManifestsNotReconciled}
	reader := &syncReader{
		machines: []clusterv1.Machine{
			machine("control-plane-1", "v1.34.0"),
		},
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
		resp := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
		g.Expect(syncer.calls).To(BeZero())
	}

	pending := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, pending)

	g.Expect(pending.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(pending.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(syncer.calls).To(Equal(1))

	syncer.err = nil

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(2))

	again := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, again)

	g.Expect(again.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(again.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(2))
}

// TestUpdateMachineSyncsAgainAfterAFailedHookCall covers the hook call that fails after the node
// staged its last Kubernetes component but before the bootstrap manifests were synced - the
// workload cluster was not reachable yet, for example. Cluster API reports the failure in the
// Machine's Updating condition, replacing the progress message of the hook, so the next call finds
// no trace of the upgrade in the Machine. The failed call recorded no synced version, so the retry
// syncs the manifests and completes the update.
func TestUpdateMachineSyncsAgainAfterAFailedHookCall(t *testing.T) {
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

	failed := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, failed)

	g.Expect(failed.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(failed.Message).To(ContainSubstring("the workload cluster is unreachable"))

	// The Machine controller writes its own message into the Updating condition of the Machine
	// after a failing hook call, and the hook is called again with that Machine.
	reader.machines[0] = machineWithUpdatingCondition(
		"control-plane-1",
		"v1.34.0",
		"UpdateMachine hook failed: please check controller logs for errors",
	)

	syncer.err = nil

	retried := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, retried)

	g.Expect(retried.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(retried.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(2), "the failed hook call did not make the retry skip the sync")
	g.Expect(reader.synced).To(Equal("v1.34.0"))
}

// TestUpdateMachineSyncsBootstrapManifestsOfAClusterWithoutKubeProxy covers a workload cluster that runs
// no kube-proxy DaemonSet, because its CNI replaces the proxy, so nothing in the workload cluster says
// which version was synced: the hook syncs once and the version
// recorded on the control plane keeps a restarted provider from syncing again on a later update.
func TestUpdateMachineSyncsBootstrapManifestsOfAClusterWithoutKubeProxy(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()

	syncer := &recordingSyncer{}
	reader := &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.33.1")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
	}

	handler := fakeHandler(applier, reader)
	handler.manifestSyncer = syncer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	for range kubernetesComponents {
		handler.UpdateMachine(context.Background(), request, &runtimehooksv1.UpdateMachineResponse{})
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), "a cluster without kube-proxy does not fail the hook")
	g.Expect(first.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1), "the hook syncs the manifests as the seed did")
	g.Expect(reader.synced).To(Equal("v1.33.1"))

	// The provider restarts and the Machine is updated again at the same Kubernetes version.
	restarted := fakeHandler(applier, reader)
	restarted.manifestSyncer = syncer

	again := &runtimehooksv1.UpdateMachineResponse{}
	restarted.UpdateMachine(context.Background(), request, again)

	g.Expect(again.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(again.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(1), "the recorded version keeps the restarted provider from syncing again")
}

// partialSyncer stands in for a sync that reaches the workload cluster but stops on one of the
// manifests. It records every manifest it managed to apply.
type partialSyncer struct {
	calls     int
	manifests []*unstructured.Unstructured
	applied   []string
	failOn    string
	err       error
}

func (s *partialSyncer) SyncManifests(_ context.Context, _ []byte, objects []*unstructured.Unstructured, _ string) error {
	s.calls++
	s.manifests = objects

	for _, object := range objects {
		if object.GetName() == s.failOn {
			return s.err
		}

		s.applied = append(s.applied, object.GetName())
	}

	return nil
}

// TestUpdateMachineSyncsAgainAfterAPartiallyAppliedSync covers the sync that applied some of the
// bootstrap manifests and then failed on another one. The failed sync records no synced version, so
// the retry syncs again rather than finishing the update with half of the manifests applied.
func TestUpdateMachineSyncsAgainAfterAPartiallyAppliedSync(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.coreDNS = "registry.k8s.io/coredns/coredns:v1.10.1"

	syncer := &partialSyncer{
		failOn: "coredns",
		err:    errors.New("the coredns Deployment of the workload cluster is not reachable"),
	}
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

	failed := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, failed)

	g.Expect(failed.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(failed.Message).To(ContainSubstring("the coredns Deployment of the workload cluster is not reachable"))
	g.Expect(reader.synced).To(BeEmpty(), "the failed sync records no version")

	syncer.failOn = ""
	syncer.err = nil

	retried := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, retried)

	g.Expect(retried.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(retried.RetryAfterSeconds).To(BeZero())
	g.Expect(syncer.calls).To(Equal(2), "the partially applied sync did not make the retry skip the sync")
	g.Expect(reader.synced).To(Equal("v1.34.0"))
}

// e2e case: the current Machine carries spec.bootstrap.dataSecretName written by the
// Machine controller, the desired Machine carries only the ConfigRef, and the TalosConfig
// changed. That is the normal in-place case, so the handler must not answer "the bootstrap
// configuration reference changes" but return the machine configuration patch.
func TestCanUpdateMachineIgnoresBootstrapMetadataWrittenByTheMachineController(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	dataSecretName := "talosconfig-1-bootstrap-data"
	configRef := clusterv1.ContractVersionedObjectReference{
		APIGroup: "bootstrap.cluster.x-k8s.io",
		Kind:     "TalosConfig",
		Name:     "talosconfig-1",
	}

	current := machine("control-plane-1", "v1.33.1")
	current.Spec.Bootstrap = clusterv1.Bootstrap{ConfigRef: configRef, DataSecretName: &dataSecretName}

	desired := machine("control-plane-1", "v1.33.1")
	desired.Spec.Bootstrap = clusterv1.Bootstrap{ConfigRef: configRef}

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
	g.Expect(resp.BootstrapConfigPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
}

// TestUpdateMachineIdempotent checks that a second call with the same desired
// configuration reports the update as finished.
func TestUpdateMachineIdempotent(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.applyRuns).To(Equal(1))

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(BeZero())
	g.Expect(applier.applyRuns).To(Equal(1))
}

// TestUpdateMachineInstallsTheInstallerOfTheMachineConfiguration checks that a machine configuration
// naming a Talos image the node does not run is applied with mode NO_REBOOT, installed on the node,
// and reported in progress until the node boots the image it installed.
func TestUpdateMachineInstallsTheInstallerOfTheMachineConfiguration(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the node has to boot the Talos image it installed")
	g.Expect(applier.applyRuns).To(Equal(1), "the machine configuration naming the installer is applied without a reboot")

	finishInstalls(handler)

	g.Expect(applier.upgrades).To(Equal([]string{"factory.talos.dev/installer/aaaaaaaa:v1.14.5"}))

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.reboots).To(Equal(1), "the node boots the installer it installed")

	rebooting := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, rebooting)

	g.Expect(rebooting.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(rebooting.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.upgrades).To(HaveLen(1), "a node that is already booting its installer is not upgraded again")
	g.Expect(applier.applyRuns).To(Equal(2))

	applier.bootNode()

	third := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, third)

	g.Expect(third.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(third.RetryAfterSeconds).To(BeZero(), "the node runs the version and the schematic the installer names")
	g.Expect(applier.upgrades).To(HaveLen(1))
}

// TestUpdateMachineRebootsTheNodeAfterTheInstallFinished checks that the hook boots the node after
// the install of the installer finished, and keeps the update in progress while the node boots.
func TestUpdateMachineRebootsTheNodeAfterTheInstallFinished(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("bbbbbbbb", "v1.14.4")),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.reboots).To(BeZero(), "the install has not finished")

	finishInstalls(handler)

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.upgrades).To(HaveLen(1))
	g.Expect(applier.reboots).To(Equal(1), "the node boots the image it installed")

	third := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, third)

	g.Expect(third.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(third.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "a rebooting node is not upgraded again")
	g.Expect(applier.upgrades).To(HaveLen(1))
	g.Expect(applier.reboots).To(Equal(1))
}

// TestUpdateMachineFailsForANodeWithoutATalosVersion checks that a node that answers without a Talos
// version fails the update: nothing is applied or installed on a node whose image is not known.
func TestUpdateMachineFailsForANodeWithoutATalosVersion(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("does not report the Talos version it runs"))
	g.Expect(resp.Message).NotTo(ContainSubstring("needs a reboot"), "what the node runs is not known, so nothing says it needs a reboot")
	g.Expect(applier.applyRuns).To(BeZero())
	g.Expect(applier.upgrades).To(BeEmpty())
}

// TestUpdateMachineWaitsForANodeThatDoesNotAnswer checks that a node that does not report its Talos
// state keeps the installer update in progress with RetryAfterSeconds.
func TestUpdateMachineWaitsForANodeThatDoesNotAnswer(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.stateError = errors.New("connection refused while reading the machine status of 10.0.0.1")
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the update is not decided while the node does not answer")
	g.Expect(applier.applyRuns).To(BeZero())
	g.Expect(applier.upgrades).To(BeEmpty())
}

// TestUpdateMachineFailsForAnInstallerTheNodeCannotUpgradeTo checks that a machine configuration
// naming an installer the node cannot take in place still fails the update of that machine.
func TestUpdateMachineFailsForAnInstallerTheNodeCannotUpgradeTo(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.15.0")),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("the Talos minor version changes"))
	g.Expect(applier.applyRuns).To(BeZero())
	g.Expect(applier.upgrades).To(BeEmpty())
}

// TestUpdateMachineFailsWhenTheNodeReportsTheUpgradeFailed checks that a node that answers the
// upgrade RPC with a failed exit code is not rebooted and is reported as a failed update.
func TestUpdateMachineFailsWhenTheNodeReportsTheUpgradeFailed(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	applier.upgradeError = errors.New("installing factory.talos.dev/installer/aaaaaaaa:v1.14.5 failed with exit code 1")
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	started := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, started)

	g.Expect(started.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))

	finishInstalls(handler)

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("installing the Talos image machine \"control-plane-1\" names"))
	g.Expect(applier.upgrades).To(HaveLen(1))
	g.Expect(applier.installed).To(BeEmpty(), "the install of the installer failed")
	g.Expect(applier.reboots).To(BeZero())
}

// TestUpdateMachineFailsWhenTheInstallerPullFails checks that a node which cannot pull the installer
// its machine configuration names is reported as a failed update: the install never started, so the
// hook does not reboot the node.
func TestUpdateMachineFailsWhenTheInstallerPullFails(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	applier.pullError = errors.New("no such image factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	started := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, started)

	g.Expect(started.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))

	finishInstalls(handler)

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("pulling the Talos installer \"factory.talos.dev/installer/aaaaaaaa:v1.14.5\""))
	g.Expect(applier.pulls).To(Equal([]string{"factory.talos.dev/installer/aaaaaaaa:v1.14.5"}))
	g.Expect(applier.upgrades).To(BeEmpty(), "the node installs an installer it could not pull")
	g.Expect(applier.reboots).To(BeZero(), "a node whose install never started is not rebooted")
}

// TestUpdateMachineDoesNotRebootAgainWithoutASuccessfulInstall checks that a node rebooted once that
// still runs the old Talos image is rebooted again only when the install of the installer finished.
func TestUpdateMachineDoesNotRebootAgainWithoutASuccessfulInstall(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)
	finishInstalls(handler)
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.reboots).To(Equal(1), "the node boots the installer the install wrote")

	// The node came back up running the Talos image it ran before, and the pull of the installer
	// fails, so the next calls have no finished install to reboot for.
	applier.stage = machineruntime.MachineStageRunning
	applier.pullError = errors.New("the node does not answer the image pull")

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)
	finishInstalls(handler)
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(applier.pulls).To(HaveLen(2), "the hook pulled the installer again after the reboot")
	g.Expect(applier.upgrades).To(HaveLen(1), "the second install installed nothing")
	g.Expect(applier.reboots).To(Equal(1), "a node that still runs the old image is rebooted only after a finished install")
}

// TestUpdateMachineDrainsTheNodeBeforeItReboots checks that the hook does not install the installer
// on, nor boot, a node whose workload still runs on it: while the drain reports pods left on the
// node, the update stays in progress with RetryAfterSeconds. Once the pods have moved, the install
// starts, and the node boots once it finished.
func TestUpdateMachineDrainsTheNodeBeforeItReboots(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	drainer := &fakeDrainer{}
	handler := fakeHandler(applier, clusterMetadata().withKubeconfig())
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

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the drain of the node is not finished")
	g.Expect(first.Message).To(ContainSubstring("draining"))
	g.Expect(drainer.drainRuns).To(Equal(1))
	g.Expect(drainer.kubeconfigs[0]).To(Equal([]byte("kubeconfig-of-test-cluster")), "the drain uses the kubeconfig of the workload cluster")
	g.Expect(drainer.addresses).To(Equal([]clusterv1.MachineAddress{{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}}))
	finishInstalls(handler)
	g.Expect(applier.pulls).To(BeEmpty(), "nothing is installed while the node is draining")
	g.Expect(applier.reboots).To(BeZero(), "a node whose workload has not moved is not rebooted")

	drainer.drained = true

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.Message).To(ContainSubstring("installing"))
	g.Expect(drainer.drainRuns).To(Equal(2))

	finishInstalls(handler)

	g.Expect(applier.upgrades).To(HaveLen(1))

	third := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, third)

	g.Expect(third.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.reboots).To(Equal(1), "the node boots the installer only after its workload left it")
}

// TestUpdateMachineUncordonsTheNodeThatBootedTheInstaller checks that the node the hook drained is
// let take workload again once it runs the installer its machine configuration names.
func TestUpdateMachineUncordonsTheNodeThatBootedTheInstaller(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	drainer := &fakeDrainer{drained: true}
	handler := fakeHandler(applier, clusterMetadata().withKubeconfig())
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
	finishInstalls(handler)
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(applier.reboots).To(Equal(1))
	g.Expect(drainer.uncordonRuns).To(BeZero(), "the node has not booted the installer yet")

	// The node came back up running the Talos image it installed.
	applier.bootNode()

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(BeZero(), "the machine runs the installer its machine configuration names")
	g.Expect(drainer.uncordonRuns).To(Equal(1), "the node that runs the installer is uncordoned")
}

// TestUpdateMachineFailsWhenTheDrainFails checks that a drain the workload cluster API rejects is a
// failed update rather than a reboot: the hook never boots a node it could not drain.
func TestUpdateMachineFailsWhenTheDrainFails(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	drainer := &fakeDrainer{drainError: errors.New("cordoning node control-plane-1 of the workload cluster: the API is unreachable")}
	handler := fakeHandler(applier, clusterMetadata().withKubeconfig())
	handler.nodeDrainer = drainer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("draining machine \"control-plane-1\" before it boots its Talos installer"))
	finishInstalls(handler)
	g.Expect(applier.pulls).To(BeEmpty(), "nothing is installed on a node that could not be drained")
	g.Expect(applier.reboots).To(BeZero())
}

// TestUpdateMachineFailsWhenRebootRequired checks the extension never applies a
// configuration the node would need a reboot for.
func TestUpdateMachineFailsWhenRebootRequired(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", rebootConfig),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(applier.applyRuns).To(BeZero())
}

// TestExtensionRBAC checks that the rules the extension needs are in the generated
// role.
func TestExtensionRBAC(t *testing.T) {
	g := NewWithT(t)

	role, err := os.ReadFile("../../config/rbac/role.yaml")
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(string(role)).To(ContainSubstring("runtime.cluster.x-k8s.io"))
	g.Expect(string(role)).To(ContainSubstring("extensionconfigs"))
	g.Expect(string(role)).To(ContainSubstring("- namespaces"))
}

// TestCanUpdateMachineRendersStrategicPatches checks that the strategicPatches of a
// generated TalosConfig are rendered with the template data the bootstrap provider builds
func TestCanUpdateMachineRendersStrategicPatches(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	current := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})
	desired := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-2"})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.PatchType).To(Equal(runtimehooksv1.JSONPatchType))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
	g.Expect(applier.applyRuns).To(BeZero())
}

// TestCanUpdateMachineRolloutForRebootRequiredRender checks that a rendered configuration
// whose change Talos can only apply after a reboot - here the machine install image, set
// through a strategic patch on a generated TalosConfig - gets no patch, so the Machine rolls out.
func TestCanUpdateMachineRolloutForRebootRequiredRender(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.15.0"}
	handler := fakeHandler(applier, clusterMetadata())

	current := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})
	desired := generatedConfig(
		[]string{hostnamePatch, `{"machine":{"install":{"image":"ghcr.io/siderolabs/installer:v1.14.5"}}}`},
		map[string]string{"hostname": "control-plane-1"},
	)

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectNoInPlaceUpdate(g, resp, applier)
}

// TestUpdateMachineNeedsAnEndpoint checks that UpdateMachine fails when the Machine status has
func TestUpdateMachineNeedsAnEndpoint(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, &fakeMetadata{})

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "control-plane-1"}},
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
	g.Expect(resp.Message).To(ContainSubstring("has no address in its status"))
	g.Expect(applier.applyRuns).To(BeZero())
	g.Expect(applier.endpoints).To(BeEmpty())
}

// TestManagerHooksReadTheTalosConfigAndAddressOfTheirCluster checks that a handler built with the
// manager client resolves the Talos API endpoint from the Machine status addresses and the
// talosconfig from the Secret of the cluster named in the request, rather than from one global
// extension setting.
func TestManagerHooksReadTheTalosConfigAndAddressOfTheirCluster(t *testing.T) {
	g := NewWithT(t)

	appliers := map[string]*fakeApplier{
		"cluster-a": newFakeApplier(),
		"cluster-b": newFakeApplier(),
	}

	configs := map[string]*talosconfig.Config{}

	client := metadataClient(
		statusMachine("control-plane-a", "cluster-a", "10.0.0.5"),
		statusMachine("control-plane-b", "cluster-b", "10.0.0.6"),
		talosConfigSecret("cluster-a", "10.0.0.5"),
		talosConfigSecret("cluster-b", "10.0.0.6"),
	)

	handler := newHandler(NewKubeMetadataReader(client), logr.Discard(), 0, func(clusterName string, config *talosconfig.Config) Applier {
		configs[clusterName] = config

		return appliers[clusterName]
	}, linkLocalEndpointRule)
	handler.manifestSyncer = nil

	cases := []struct {
		clusterName string
		machineName string
		address     string
	}{
		{clusterName: "cluster-a", machineName: "control-plane-a", address: "10.0.0.5"},
		{clusterName: "cluster-b", machineName: "control-plane-b", address: "10.0.0.6"},
	}

	for _, test := range cases {
		resp := &runtimehooksv1.CanUpdateMachineResponse{}
		handler.CanUpdateMachine(context.Background(), dataCanUpdateRequest(test.clusterName, test.machineName), resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
		g.Expect(appliers[test.clusterName].dryRunRuns).To(Equal(1))
		g.Expect(appliers[test.clusterName].endpoints).To(ContainElement(test.address))
		g.Expect(configs[test.clusterName].Contexts[test.clusterName].Endpoints).To(ContainElement(test.address))
	}

	g.Expect(appliers["cluster-a"].endpoints).To(ContainElement("10.0.0.5"))
	g.Expect(appliers["cluster-b"].endpoints).To(ContainElement("10.0.0.6"))
}

func statusMachine(name, clusterName, address string) *clusterv1.Machine {
	return &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       clusterv1.MachineSpec{ClusterName: clusterName},
		Status: clusterv1.MachineStatus{
			Addresses: clusterv1.MachineAddresses{
				{Type: clusterv1.MachineInternalIP, Address: address},
			},
		},
	}
}

func talosConfigSecret(clusterName, endpoint string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterName + talosConfigSecretName,
			Namespace: "default",
		},
		Data: map[string][]byte{
			talosConfigSecretKey: fakeTalosConfig(clusterName, endpoint),
		},
	}
}

func managerMachine(clusterName, name string) clusterv1.Machine {
	return clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: clusterv1.MachineSpec{
			ClusterName:       clusterName,
			Version:           "v1.33.1",
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TalosInfraMachine", Name: "infra-machine"},
		},
	}
}

func dataCanUpdateRequest(clusterName, machineName string) *runtimehooksv1.CanUpdateMachineRequest {
	machine := managerMachine(clusterName, machineName)

	return &runtimehooksv1.CanUpdateMachineRequest{
		Current: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               machine,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", baseConfig),
		},
		Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               machine,
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}
}

// TestUpdateMachineWorkerMachineCompletes checks that a Machine whose node reports only a kubelet still
// completes the staged apply.
func TestUpdateMachineWorkerMachineCompletes(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = NodeStatus{Kubelet: "ghcr.io/siderolabs/kubelet:v1.33.1-fat"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("worker-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)
	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)
	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(BeZero(), "worker node never reports the update complete; applyRuns=%d", applier.applyRuns)
}

// TestCanUpdateMachineRolloutForWorkerMachineKubernetesVersion checks that a Kubernetes version change of a Machine
// whose node runs no control-plane components is not handled in place.
func TestCanUpdateMachineRolloutForWorkerMachineKubernetesVersion(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = NodeStatus{Kubelet: "ghcr.io/siderolabs/kubelet:v1.33.1-fat"}
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", changedConfig), "talos-image", "v1.33.1", "v1.34.0"), resp)

	expectNoInPlaceUpdate(g, resp, applier)
}

// TestRebootRequiredReasonIsNotTalosVersionAware checks the cheap guard in front of the
// DryRun: only the paths Talos can never apply after booting the node again are listed, and
// a change under machine/env is left to the node, because whether Talos applies it live
// depends on the version the node runs.
func TestRebootRequiredReasonIsNotTalosVersionAware(t *testing.T) {
	g := NewWithT(t)

	envChange := []jsonPatchOp{{Op: "replace", Path: "/machine/env/E2E_REBOOT_REQUIRED", Value: "1"}}

	g.Expect(rebootRequiredReason(envChange)).To(BeEmpty(), "machine/env is decided by the DryRun of the node, not by its Talos version")

	g.Expect(rebootRequiredReason([]jsonPatchOp{{Op: "replace", Path: "/machine/install/image", Value: "ghcr.io/siderolabs/talos:v1.14.6"}})).To(BeEmpty(), "the installer is decided against the image the node runs")
}

// TestRebootRequiredReasonOnlyGuardsWhatTalosCannotJudge checks the paths the guard in front of
// the DryRun keeps: the cluster identity, which configDiff reports with the paths Talos keys its
// settings by. The machine install settings and every other machine configuration document are
// left to the DryRun of the node.
func TestRebootRequiredReasonOnlyGuardsWhatTalosCannotJudge(t *testing.T) {
	g := NewWithT(t)

	ops, err := configDiff([]byte(baseConfig), []byte(clusterTokenConfig))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rebootRequiredReason(ops)).NotTo(BeEmpty(), "a change of cluster/token rolls out")

	ops, err = configDiff([]byte(baseConfig), []byte(rebootConfig))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rebootRequiredReason(ops)).To(BeEmpty(), "Talos reads machine/install only when it installs")

	for _, path := range []string{"/cluster/id", "/cluster/secret", "/cluster/token"} {
		g.Expect(rebootRequiredReason([]jsonPatchOp{{Op: "replace", Path: path, Value: "changed"}})).NotTo(BeEmpty(), path+" is a change Talos cannot apply without a reboot")
	}

	// machine/boot and machine/swap are not keys of the v1alpha1 machine configuration of the
	// Talos machinery release the provider pins, so the guard has no entry for them.
	for _, path := range []string{"/machine/install", "/machine/install/extraKernelArgs", "/machine/boot", "/machine/swap"} {
		g.Expect(rebootRequiredReason([]jsonPatchOp{{Op: "replace", Path: path, Value: "changed"}})).To(BeEmpty(), path+" is decided by the DryRun of the node")
	}

	g.Expect(rebootRequiredReason([]jsonPatchOp{{Op: "add", Path: "/document/VolumeConfig/nvme", Value: map[string]any{}}})).To(BeEmpty(), "a document other than the machine and cluster settings is decided by the DryRun")
}

// TestPlanInPlaceUpdateNamesTheInstallerDecision checks that an installer change the node cannot
// take in place is refused with what the decision about that installer found, and never reaches the
// DryRun of the node.
func TestPlanInPlaceUpdateNamesTheInstallerDecision(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		node    TalosImage
		desired string
		reason  string
	}{
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			desired: installerConfig("bbbbbbbb", "v1.15.1"),
			reason:  "the Talos minor version changes",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			desired: installerConfig("aaaaaaaa", "v1.14.3"),
			reason:  "the Talos installer changes from v1.14.4 to v1.14.3",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			desired: "version: v1alpha1\nmachine:\n  install:\n    image: ghcr.io/siderolabs/talos:v1.14.4\n  network:\n    hostname: control-plane-1\n  files:\n    - path: /var/inplace/first\n      content: original\ncluster:\n  token: bootstrap-token\n",
			reason:  `the installer "ghcr.io/siderolabs/talos" cannot be compared with the image the node runs`,
		},
	} {
		applier := newFakeApplier()
		applier.image = test.node
		handler := fakeHandler(applier, clusterMetadata())

		plan, err := handler.planInPlaceUpdate(context.Background(),
			talosConfig("talosconfig-1", baseConfig),
			talosConfig("talosconfig-1", test.desired),
			machine("control-plane-1", "v1.33.1"),
			machine("control-plane-1", "v1.33.1"),
		)
		g.Expect(err).NotTo(HaveOccurred())

		g.Expect(plan.reason).To(Equal(test.reason), test.desired)
		g.Expect(plan.ops).To(BeEmpty(), "a change of the machine install image is not patched in place")
		g.Expect(applier.dryRunRuns).To(BeZero())
	}
}

// TestPlanInPlaceUpdatePlansAnInPlaceTalosUpgrade checks that a machine configuration whose only
// change Talos cannot apply without a reboot is its install image, and that image updates the Talos
// the node runs without a boot, is planned in place. The configuration the plan hands to the DryRun
// still names the installer the node runs, so the node answers for every other part of the change.
func TestPlanInPlaceUpdatePlansAnInPlaceTalosUpgrade(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		node    TalosImage
		current string
		desired string
		keeps   string
	}{
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: installerConfig("aaaaaaaa", "v1.14.5"),
			keeps:   "factory.talos.dev/installer/aaaaaaaa:v1.14.4",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: baseConfig,
			desired: installerConfig("bbbbbbbb", "v1.14.4"),
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: baseConfig,
			desired: installerConfig("bbbbbbbb", "v1.14.5"),
		},
		{
			node:    TalosImage{Version: "v1.14.4"},
			current: baseConfig,
			desired: installerConfig("bbbbbbbb", "v1.14.5"),
		},
	} {
		applier := newFakeApplier()
		applier.image = test.node
		handler := fakeHandler(applier, clusterMetadata())

		plan, err := handler.planInPlaceUpdate(context.Background(),
			talosConfig("talosconfig-1", test.current),
			talosConfig("talosconfig-1", test.desired),
			machine("control-plane-1", "v1.33.1"),
			machine("control-plane-1", "v1.33.1"),
		)
		g.Expect(err).NotTo(HaveOccurred())

		g.Expect(plan.reason).To(BeEmpty(), test.desired)
		g.Expect(plan.ops).NotTo(BeEmpty(), "the installer of the machine configuration is patched in place")
		g.Expect(applier.dryRunRuns).To(BeZero(), "the plan itself does not ask the node")

		if test.keeps == "" {
			g.Expect(string(plan.config)).NotTo(ContainSubstring("install:"), "the DryRun runs without the installer the node installs")
		} else {
			g.Expect(string(plan.config)).To(ContainSubstring(test.keeps), "the DryRun keeps the installer the node runs")
		}
	}
}

// TestPlanInPlaceUpdatePlansAnInstallChangeWithTheInstallerTheNodeRuns checks that a machine install
// block naming the installer the node already runs, together with another install setting, is
// planned for the DryRun of the node rather than refused: there is nothing to install or boot.
func TestPlanInPlaceUpdatePlansAnInstallChangeWithTheInstallerTheNodeRuns(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	plan, err := handler.planInPlaceUpdate(context.Background(),
		talosConfig("talosconfig-1", baseConfig),
		talosConfig("talosconfig-1", installDiskConfig),
		machine("control-plane-1", "v1.33.1"),
		machine("control-plane-1", "v1.33.1"),
	)
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(plan.reason).To(BeEmpty())
	g.Expect(string(plan.config)).To(ContainSubstring("disk: /dev/sda"))
	g.Expect(string(plan.config)).To(ContainSubstring("factory.talos.dev/installer/aaaaaaaa:v1.14.4"))
}

// TestPlanInPlaceUpdateFailsAnInstallerChangeForANodeThatDoesNotAnswer checks that an installer
// change on a node that cannot report its Talos image is an error, which Cluster API retries: a
// refusal would replace the machine.
func TestPlanInPlaceUpdateFailsAnInstallerChangeForANodeThatDoesNotAnswer(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.imageError = errors.New("connection refused while reading the Talos version of 10.0.0.1")
	handler := fakeHandler(applier, clusterMetadata())

	plan, err := handler.planInPlaceUpdate(context.Background(),
		talosConfig("talosconfig-1", baseConfig),
		talosConfig("talosconfig-1", installerConfig("bbbbbbbb", "v1.14.4")),
		machine("control-plane-1", "v1.33.1"),
		machine("control-plane-1", "v1.33.1"),
	)
	g.Expect(err).To(MatchError(ContainSubstring("connection refused")))
	g.Expect(plan).To(Equal(inPlacePlan{}))
}

// TestCanUpdateMachineFailsAnInstallerChangeForANodeThatDoesNotAnswer checks the answer of the hook
// to an installer change on a node that cannot report its Talos image: Failure with no patch, which
// keeps the control plane from replacing the machine.
func TestCanUpdateMachineFailsAnInstallerChangeForANodeThatDoesNotAnswer(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.imageError = errors.New("connection refused while reading the Talos version of 10.0.0.1")
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(
		talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")),
		talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		"talos-image", "v1.33.1", "v1.33.1"), resp)

	expectHookFailure(g, resp, applier)
	g.Expect(resp.Message).To(ContainSubstring("connection refused"))
}

// TestPlanInPlaceUpdateRefusesAnInstallerNoNodeInstallsInPlaceWithoutAskingTheNode checks that an
// installer that is never installed in place, here one without a Talos version, is refused without
// the node: a node that does not answer must not hold up the rollout that replaces it.
func TestPlanInPlaceUpdateRefusesAnInstallerNoNodeInstallsInPlaceWithoutAskingTheNode(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.imageError = errors.New("connection refused while reading the Talos version of 10.0.0.1")
	handler := fakeHandler(applier, clusterMetadata())

	plan, err := handler.planInPlaceUpdate(context.Background(),
		talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")),
		talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "latest")),
		machine("control-plane-1", "v1.33.1"),
		machine("control-plane-1", "v1.33.1"),
	)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(plan.reason).To(ContainSubstring("has no Talos version"))
}

// TestCanUpdateMachineDryRunForExtensionDocumentChange checks that a change to a machine
// configuration document other than the machine and cluster settings is not refused by the reboot
// guard: it reaches the DryRun of the node, which decides it.
func TestCanUpdateMachineDryRunForExtensionDocumentChange(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", volumeConfig), talosConfig("talosconfig-1", changedVolumeConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1), "the DryRun of the node decides a change in an extension document")
}

// TestCanUpdateMachineInPlaceForATalosInstallerUpgrade checks that a Machine whose only change Talos
// cannot apply without a reboot is the installer of its machine configuration, and whose node runs a
// Talos image that installer updates in place, is patched. The node DryRuns the configuration without
// the installer it is about to install.
func TestCanUpdateMachineInPlaceForATalosInstallerUpgrade(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		node    TalosImage
		current string
		desired string
		keeps   string
	}{
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: installerConfig("aaaaaaaa", "v1.14.5"),
			keeps:   "factory.talos.dev/installer/aaaaaaaa:v1.14.4",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: installerConfig("bbbbbbbb", "v1.14.4"),
			keeps:   "factory.talos.dev/installer/aaaaaaaa:v1.14.4",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: unattendedInstallerConfig("aaaaaaaa", "v1.14.4", true),
			desired: unattendedInstallerConfig("aaaaaaaa", "v1.14.5", true),
			keeps:   "factory.talos.dev/installer/aaaaaaaa:v1.14.4",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: unattendedInstallerConfig("aaaaaaaa", "v1.14.5", true),
			keeps:   "factory.talos.dev/installer/aaaaaaaa:v1.14.4",
		},
	} {
		applier := newFakeApplier()
		applier.image = test.node
		handler := fakeHandler(applier, clusterMetadata())

		resp := &runtimehooksv1.CanUpdateMachineResponse{}
		handler.CanUpdateMachine(context.Background(),
			canUpdateRequest(talosConfig("talosconfig-1", test.current), talosConfig("talosconfig-1", test.desired), "talos-image", "v1.33.1", "v1.33.1"),
			resp,
		)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.desired)
		g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty(), "the installer the machine configuration names is patched in place")
		g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
		g.Expect(applier.dryRunRuns).To(Equal(1))
		g.Expect(applier.dryRunConfigs[0]).NotTo(ContainSubstring("v1.14.5"), "the DryRun of the node runs without the installer it installs")
		g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring(test.keeps), "the DryRun keeps the installer the node runs")
	}
}

// TestCanUpdateMachineNoPatchForATalosInstallerRollout checks the installer changes that still roll
// the Machine out: the installer of another Talos minor version and an older installer.
func TestCanUpdateMachineNoPatchForATalosInstallerRollout(t *testing.T) {
	g := NewWithT(t)

	for _, test := range []struct {
		node    TalosImage
		current string
		desired string
		reason  string
	}{
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: installerConfig("aaaaaaaa", "v1.15.0"),
			reason:  "the Talos minor version changes",
		},
		{
			node:    TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"},
			current: installerConfig("aaaaaaaa", "v1.14.4"),
			desired: installerConfig("aaaaaaaa", "v1.14.3"),
			reason:  "the Talos installer changes from v1.14.4 to v1.14.3",
		},
	} {
		applier := newFakeApplier()
		applier.image = test.node
		handler := fakeHandler(applier, clusterMetadata())

		resp := &runtimehooksv1.CanUpdateMachineResponse{}
		handler.CanUpdateMachine(context.Background(),
			canUpdateRequest(talosConfig("talosconfig-1", test.current), talosConfig("talosconfig-1", test.desired), "talos-image", "v1.33.1", "v1.33.1"),
			resp,
		)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), test.reason)
		g.Expect(resp.BootstrapConfigPatch.Patch).To(BeEmpty(), test.reason)
		g.Expect(applier.dryRunRuns).To(BeZero(), test.reason)
	}
}

// TestCanUpdateMachineNoPatchForClusterIdentity checks the reboot guard still refuses the changes
// Talos can only apply after a reboot: the cluster identity of the v1alpha1 document.
func TestCanUpdateMachineNoPatchForClusterIdentity(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", baseConfig), talosConfig("talosconfig-1", clusterTokenConfig), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	expectNoInPlaceUpdate(g, resp, applier)
}

// TestUpdateMachineWaitsForMetadataBeforeApplyingConfiguration covers the two-phase bootstrap
// of a Metal3/CAPM3 machine: metadataFrom is set, but the metadata secret the infrastructure
// provider writes after the bootstrap data does not exist yet, so the rendered configuration
// is the phase-1 configuration, without the strategic patches that still contain template
// expressions. Applying it would give the node a machine configuration that is missing the
// patches its metadata renders, so the hook reports the update as in progress and Cluster API
func TestUpdateMachineWaitsForMetadataBeforeApplyingConfiguration(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	metadata := clusterMetadata()
	handler := fakeHandler(applier, metadata)

	config := talosConfigRaw("talosconfig-2", map[string]any{
		"talosVersion": "v1.14.0",
		"data":         baseConfig,
		"metadataFrom": map[string]any{"secretRef": map[string]any{"name": "workers-metadata"}},
		"strategicPatches": []string{
			"machine:\n  sysctls:\n    net.ipv4.tcp_keepalive_time: \"{{ .keepalive }}\"\n",
		},
	})

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("worker-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       config,
		},
	}

	pending := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, pending)

	g.Expect(pending.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(pending.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the machine stays in progress while its metadata is missing")
	g.Expect(applier.applyRuns).To(BeZero(), "the phase-1 configuration is not applied to the node")
	g.Expect(applier.applied["10.0.0.2"]).To(BeEmpty())

	// The infrastructure provider has created the metadata claim, so the retry renders the
	// whole configuration and applies it.
	metadata.withMetadata("workers-metadata", "keepalive: \"1000\"\n")

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.applyRuns).To(Equal(1))
	g.Expect(applier.applied["10.0.0.2"]).To(ContainSubstring("tcp_keepalive_time"))
	g.Expect(applier.applied["10.0.0.2"]).To(ContainSubstring("1000"))
}

// installSettingsConfig is installerConfig with install settings besides the image, which Talos
// reads only when it installs.
func installSettingsConfig(schematic, version string) string {
	return strings.Replace(installerConfig(schematic, version), "  network:\n",
		"    disk: /dev/sda\n    extraKernelArgs:\n      - e2e.mark=1\n  network:\n", 1)
}

// TestCanUpdateMachineInPlaceForAnInstallSettingsChange checks that a change of the machine install
// settings that keeps the installer is patched in place after the DryRun of the node, rather than
// rolling the Machine out.
func TestCanUpdateMachineInPlaceForAnInstallSettingsChange(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.4")), talosConfig("talosconfig-1", installSettingsConfig("aaaaaaaa", "v1.14.4")), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty(), "the install settings are patched in place")
	g.Expect(applier.dryRunRuns).To(Equal(1), "the DryRun of the node decides the install settings")
	g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring("e2e.mark=1"))
}

// TestUpdateMachineAppliesAnInstallSettingsChangeWithoutARebootOrInstall checks that the node gets
// a change of its install settings with mode NO_REBOOT and is neither upgraded nor rebooted for it.
func TestUpdateMachineAppliesAnInstallSettingsChangeWithoutARebootOrInstall(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installSettingsConfig("aaaaaaaa", "v1.14.4")),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.applyRuns).To(Equal(1))

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero(), "the node runs the configuration")
	g.Expect(applier.upgrades).To(BeEmpty(), "nothing is installed for the install settings")
	g.Expect(applier.reboots).To(BeZero(), "the node is not rebooted for the install settings")
}

// TestCanUpdateMachineInPlaceForAnUnattendedInstallProvisioningChange checks that a change of the
// provisioning of an UnattendedInstallConfig that keeps its installer is left to the DryRun of the
// node, like the machine install settings.
func TestCanUpdateMachineInPlaceForAnUnattendedInstallProvisioningChange(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(talosConfig("talosconfig-1", unattendedInstallerConfig("aaaaaaaa", "v1.14.4", true)), talosConfig("talosconfig-1", unattendedInstallerConfig("aaaaaaaa", "v1.14.4", false)), "talos-image", "v1.33.1", "v1.33.1"),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty(), "the provisioning is patched in place")
	g.Expect(applier.dryRunRuns).To(Equal(1), "the DryRun of the node decides the provisioning")
	g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring("wipe: false"))
}

// TestUpdateMachineInstallsTheInstallerOfAnUnattendedInstallConfig checks that the node installs
// the installer an UnattendedInstallConfig names, and that the DryRun before it keeps the
// provisioning of that document without the installer.
func TestUpdateMachineInstallsTheInstallerOfAnUnattendedInstallConfig(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	handler := fakeHandler(applier, clusterMetadata())

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", unattendedInstallerConfig("aaaaaaaa", "v1.14.5", true)),
		},
	}

	resp := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), resp.Message)
	g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the node has to boot the Talos image it installed")
	g.Expect(applier.dryRunConfigs[0]).NotTo(ContainSubstring("v1.14.5"), "the DryRun runs without the installer the node installs")
	g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring("wipe: true"), "the DryRun keeps the provisioning")

	finishInstalls(handler)

	g.Expect(applier.upgrades).To(Equal([]string{"factory.talos.dev/installer/aaaaaaaa:v1.14.5"}))
}

// TestUpdateMachineWaitsForAControlPlaneNodeBackInService checks that a control-plane Machine whose
// configuration is applied stays in progress until its etcd member is healthy and its node and
// control-plane pods are Ready.
func TestUpdateMachineWaitsForAControlPlaneNodeBackInService(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.etcdErrors = map[string]error{"10.0.0.1": errors.New(`the etcd member of Talos node "10.0.0.1" reports errors: not started`)}
	drainer := &fakeDrainer{drained: true, notReady: `pod kube-system/kube-scheduler-cp-1 is not Ready`}

	handler := fakeHandler(applier, &syncReader{
		machines:   []clusterv1.Machine{machine("control-plane-1", "v1.33.1")},
		kubeconfig: []byte("kubeconfig-of-test-cluster"),
		synced:     "v1.33.1",
	})
	handler.manifestSyncer = &recordingSyncer{}
	handler.nodeDrainer = drainer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	applied := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, applied)
	g.Expect(applied.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))

	etcdDown := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, etcdDown)

	g.Expect(etcdDown.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(etcdDown.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(etcdDown.Message).To(ContainSubstring("not started"))
	g.Expect(drainer.readyChecks).To(BeEmpty(), "the node is read only after its etcd member is healthy")

	applier.etcdErrors = nil

	podDown := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, podDown)

	g.Expect(podDown.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(podDown.Message).To(ContainSubstring("kube-scheduler-cp-1 is not Ready"))
	g.Expect(drainer.readyChecks).To(Equal([]bool{true}), "a control-plane node is checked with its control-plane pods")

	drainer.notReady = ""

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(done.RetryAfterSeconds).To(BeZero())
	g.Expect(applier.applyRuns).To(Equal(1))
}

// TestUpdateMachineWaitsForAWorkerNodeToBeReady checks that a worker Machine stays in progress until
// its node is Ready, with no etcd member or control-plane pod to wait for.
func TestUpdateMachineWaitsForAWorkerNodeToBeReady(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.etcdErrors = map[string]error{"10.0.0.2": errors.New("a worker runs no etcd member")}
	drainer := &fakeDrainer{drained: true, notReady: `node "worker-1" is not Ready`}
	handler := fakeHandler(applier, clusterMetadata())
	handler.nodeDrainer = drainer

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("worker-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", changedConfig),
		},
	}

	applied := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, applied)

	waiting := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, waiting)

	g.Expect(waiting.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(waiting.Message).To(ContainSubstring(`node "worker-1" is not Ready`))
	g.Expect(drainer.readyChecks).To(Equal([]bool{false}))

	drainer.notReady = ""

	done := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, done)

	g.Expect(done.RetryAfterSeconds).To(BeZero())
}
