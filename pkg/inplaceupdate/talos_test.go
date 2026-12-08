// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/state"
	. "github.com/onsi/gomega"
	"github.com/pkg/errors"
	common "github.com/siderolabs/talos/pkg/machinery/api/common"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/k8s"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
)

// nodeState stands in for the COSI state of one Talos node. It answers the reads of
// nodeStatusOf with the resources a real Talos v1.14 node reports, records the metadata
// of every read, and can be made to fail.
type nodeState struct {
	resources map[string]resource.Resource
	fail      error
	reads     []nodeRead
}

type nodeRead struct {
	pointer resource.Pointer
	node    []string
	nodes   []string
}

func newNodeState(resources ...resource.Resource) *nodeState {
	state := &nodeState{resources: map[string]resource.Resource{}}

	for _, res := range resources {
		state.resources[resourceKey(res.Metadata())] = res
	}

	return state
}

func resourceKey(pointer resource.Pointer) string {
	return pointer.Namespace() + "/" + pointer.Type() + "/" + pointer.ID()
}

func (s *nodeState) Get(ctx context.Context, pointer resource.Pointer, options ...state.GetOption) (resource.Resource, error) {
	read := nodeRead{pointer: pointer}

	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		read.node = md.Get("node")
		read.nodes = md.Get("nodes")
	}

	s.reads = append(s.reads, read)

	if s.fail != nil && (pointer.Type() == k8s.APIServerConfigType || pointer.Type() == k8s.ControllerManagerConfigType || pointer.Type() == k8s.SchedulerConfigType) {
		return nil, s.fail
	}

	res, ok := s.resources[resourceKey(pointer)]
	if !ok {
		return nil, notFoundError{pointer: pointer}
	}

	return res, nil
}

func (s *nodeState) List(ctx context.Context, kind resource.Kind, options ...state.ListOption) (resource.List, error) {
	list := resource.List{}

	for _, res := range s.resources {
		if res.Metadata().Namespace() == kind.Namespace() && res.Metadata().Type() == kind.Type() {
			list.Items = append(list.Items, res)
		}
	}

	return list, nil
}

// notFoundError implements state.ErrNotFound, the way the COSI runtime reports a resource
// that does not exist.
type notFoundError struct {
	pointer resource.Pointer
}

func (e notFoundError) Error() string {
	return fmt.Sprintf("resource %s/%s/%s not found", e.pointer.Namespace(), e.pointer.Type(), e.pointer.ID())
}

func (e notFoundError) NotFoundError() {}

// controlPlaneResources are the resources a Talos v1.14 control-plane node reports for its
// Kubernetes components: the final- configurations of the static pods, the bootstrap
// manifests and the kubelet specification.
func controlPlaneResources(image string) []resource.Resource {
	apiserver := k8s.NewAPIServerConfig(k8s.FinalAPIServerConfigID)
	apiserver.TypedSpec().Image = "registry.k8s.io/kube-apiserver:" + image
	apiserver.TypedSpec().EtcdServers = []string{"https://10.67.244.22:2379"}

	controllerManager := k8s.NewControllerManagerConfig(k8s.FinalControllerManagerConfigID)
	controllerManager.TypedSpec().Image = "registry.k8s.io/kube-controller-manager:" + image

	scheduler := k8s.NewSchedulerConfig(k8s.FinalSchedulerConfigID)
	scheduler.TypedSpec().Image = "registry.k8s.io/kube-scheduler:" + image

	manifests := k8s.NewBootstrapManifestsConfig()
	manifests.TypedSpec().ProxyImage = "registry.k8s.io/kube-proxy:" + image

	kubelet := k8s.NewKubeletSpec(k8s.NamespaceName, k8s.KubeletID)
	kubelet.TypedSpec().Image = "ghcr.io/siderolabs/kubelet:" + image + "-fat"

	return []resource.Resource{apiserver, controllerManager, scheduler, manifests, kubelet}
}

func TestNodeStatusReportsTheControlPlaneOfATalosNode(t *testing.T) {
	g := NewWithT(t)

	node := newNodeState(controlPlaneResources("v1.36.6")...)
	reader := state.CoreStateReader(node)

	status, err := nodeStatusOf(context.Background(), reader, "10.67.244.22")
	g.Expect(err).To(BeNil())
	g.Expect(status.APIServer).To(Equal("registry.k8s.io/kube-apiserver:v1.36.6"))
	g.Expect(status.ControllerManager).To(Equal("registry.k8s.io/kube-controller-manager:v1.36.6"))
	g.Expect(status.Scheduler).To(Equal("registry.k8s.io/kube-scheduler:v1.36.6"))
	g.Expect(status.Proxy).To(Equal("registry.k8s.io/kube-proxy:v1.36.6"))
	g.Expect(status.Kubelet).To(Equal("ghcr.io/siderolabs/kubelet:v1.36.6-fat"))
	g.Expect(status.Etcd).To(ContainElement("https://10.67.244.22:2379"))
	g.Expect(status.hasControlPlane()).To(BeTrue())
}

// Every read has to be addressed to the one node of the machine. WithNodes is deprecated
// and lets apid aggregate the answers of all endpoints, so a read through it is not a read
// of that node's resources.
func TestNodeStatusReadsAreAddressedToTheNode(t *testing.T) {
	g := NewWithT(t)

	node := newNodeState(controlPlaneResources("v1.36.6")...)

	_, err := nodeStatusOf(context.Background(), state.CoreStateReader(node), "10.67.244.22")
	g.Expect(err).To(BeNil())
	g.Expect(node.reads).NotTo(BeEmpty())

	for _, read := range node.reads {
		g.Expect(read.node).To(ContainElement("10.67.244.22"))
		g.Expect(read.nodes).To(BeEmpty())
	}
}

// A node whose component configuration is not rendered yet (the plain resource exists, the
// final- one does not) is still reported.
func TestNodeStatusFallsBackToThePlainComponentConfig(t *testing.T) {
	g := NewWithT(t)

	apiserver := k8s.NewAPIServerConfig(k8s.APIServerConfigID)
	apiserver.TypedSpec().Image = "registry.k8s.io/kube-apiserver:v1.36.6"
	apiserver.TypedSpec().EtcdServers = []string{"https://10.67.244.22:2379"}

	node := newNodeState(apiserver)

	reader := state.CoreStateReader(node)
	status, err := nodeStatusOf(context.Background(), reader, "10.67.244.22")
	g.Expect(err).To(BeNil())
	g.Expect(status.APIServer).To(Equal("registry.k8s.io/kube-apiserver:v1.36.6"))
	g.Expect(status.hasControlPlane()).To(BeTrue())
}

// A worker Machine reports no Kubernetes component resources at all, which is not an error:
// the extension leaves it to a rollout.
func TestNodeStatusOfANodeWithoutKubernetesComponents(t *testing.T) {
	g := NewWithT(t)

	node := newNodeState()

	reader := state.CoreStateReader(node)
	status, err := nodeStatusOf(context.Background(), reader, "10.67.244.22")
	g.Expect(err).To(BeNil())
	g.Expect(status.hasKubernetes()).To(BeFalse())
	g.Expect(status.hasControlPlane()).To(BeFalse())
}

// A read that fails for a reason other than "the resource does not exist" must not be
// swallowed into an empty NodeStatus: it makes a control-plane node look like a worker, and
// then the staged Kubernetes update never starts.
func TestNodeStatusDoesNotSwallowReadErrors(t *testing.T) {
	g := NewWithT(t)

	node := newNodeState(controlPlaneResources("v1.36.6")...)
	node.fail = fmt.Errorf("connection reset while reading the node state")

	reader := state.CoreStateReader(node)
	status, err := nodeStatusOf(context.Background(), reader, "10.67.244.22")
	g.Expect(err).NotTo(BeNil())
	g.Expect(err.Error()).To(ContainSubstring("10.67.244.22"))
	g.Expect(status).To(Equal(NodeStatus{}))
}

// bootstrapManifestResources are the resources of a control-plane node that applies the built-in
// CoreDNS manifest, one URL extra manifest and one inline manifest.
func bootstrapManifestResources() []resource.Resource {
	config := k8s.NewExtraManifestsConfig()
	config.TypedSpec().ExtraManifests = []k8s.ExtraManifest{
		{Name: "extra-0-cilium.yaml", URL: "https://example.com/cilium.yaml", Priority: "99"},
		{Name: "kube-vip", Priority: "99", InlineManifest: "kind: DaemonSet"},
	}

	manifest := func(id, kind, name string) *k8s.Manifest {
		res := k8s.NewManifest(k8s.ControlPlaneNamespaceName, id)
		res.TypedSpec().Items = []k8s.SingleManifest{{Object: map[string]any{
			"kind":     kind,
			"metadata": map[string]any{"name": name},
		}}}

		return res
	}

	return []resource.Resource{
		config,
		manifest("11-core-dns", "Deployment", "coredns"),
		manifest("99-extra-0-cilium.yaml", "DaemonSet", "cilium"),
		manifest("99-kube-vip", "DaemonSet", "kube-vip-ds"),
	}
}

func TestBootstrapManifestsOfReadsEveryManifestOfTheNode(t *testing.T) {
	g := NewWithT(t)

	objects, err := bootstrapManifestsOf(context.Background(), newNodeState(bootstrapManifestResources()...))
	g.Expect(err).To(Succeed())

	names := []string{}
	for _, object := range objects {
		names = append(names, object.GetName())
	}

	g.Expect(names).To(ConsistOf("coredns", "cilium", "kube-vip-ds"))
}

// Talos removes every extra and inline Manifest while the node has no ExtraManifestsConfig, so a
// list read then holds only the built-ins.
func TestBootstrapManifestsOfRefusesANodeWithoutItsExtraManifestsConfig(t *testing.T) {
	g := NewWithT(t)

	resources := bootstrapManifestResources()[1:2]

	_, err := bootstrapManifestsOf(context.Background(), newNodeState(resources...))
	g.Expect(errors.Is(err, errBootstrapManifestsIncomplete)).To(BeTrue(), "error: %v", err)
}

func TestBootstrapManifestsOfRefusesANodeMissingAManifestOfItsConfiguration(t *testing.T) {
	g := NewWithT(t)

	resources := bootstrapManifestResources()

	_, err := bootstrapManifestsOf(context.Background(), newNodeState(resources[0], resources[1], resources[3]))
	g.Expect(errors.Is(err, errBootstrapManifestsIncomplete)).To(BeTrue(), "error: %v", err)
	g.Expect(err.Error()).To(ContainSubstring("99-extra-0-cilium.yaml"))
}

func TestNodeStatusRequiresAnEndpoint(t *testing.T) {
	g := NewWithT(t)

	_, err := NewTalosApplier(nil).NodeStatus(context.Background(), "")
	g.Expect(err).NotTo(BeNil())
}

// TestTalosImageRequiresAnEndpoint checks that the Talos image of a machine is not read from an
// empty address.
func TestTalosImageRequiresAnEndpoint(t *testing.T) {
	g := NewWithT(t)

	image, err := NewTalosApplier(nil).TalosImage(context.Background(), "")
	g.Expect(err).NotTo(BeNil())
	g.Expect(image).To(Equal(TalosImage{}))
}

// A node the applier cannot reach is an error for the Talos image read as well, so a hook never
// decides an installer change from an empty version.
func TestTalosImageOfAnUnreachableNodeIsAnError(t *testing.T) {
	g := NewWithT(t)

	ctx, cancel := context.WithTimeout(context.Background(), DefaultRequestTimeout)
	defer cancel()

	image, err := NewTalosApplier(nil).TalosImage(ctx, "127.0.0.1:30000")
	g.Expect(err).NotTo(BeNil())
	g.Expect(err.Error()).To(ContainSubstring("127.0.0.1:30000"))
	g.Expect(image).To(Equal(TalosImage{}))
}

// TestImageFactorySchematicOfANode reads the Image Factory schematic a node reports, and finds
// none on a node that has no such resource.
func TestImageFactorySchematicOfANode(t *testing.T) {
	g := NewWithT(t)

	schematic := runtime.NewImageFactorySchematic(runtime.NamespaceName, runtime.ImageFactorySchematicID)
	schematic.TypedSpec().SchematicID = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"
	schematic.TypedSpec().Flavor = "talos"
	schematic.TypedSpec().APIURL = "https://factory.talos.dev"

	node := newNodeState(schematic)

	id, err := imageFactorySchematicOf(context.Background(), state.CoreStateReader(node), "10.67.244.22")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(id).To(Equal("376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"))
	g.Expect(node.reads).NotTo(BeEmpty())

	for _, read := range node.reads {
		g.Expect(read.node).To(ContainElement("10.67.244.22"))
		g.Expect(read.nodes).To(BeEmpty())
	}

	id, err = imageFactorySchematicOf(context.Background(), state.CoreStateReader(newNodeState()), "10.67.244.22")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(id).To(BeEmpty(), "a node that was not booted from an Image Factory image has no schematic")
}

// TestApplyStatusOfATalosImmediateModeRefusal checks that Talos before v1.14 answers a request with mode
// ApplyConfigurationRequest_NO_REBOOT for a change it cannot apply without booting the node with gRPC status
// InvalidArgument and the message "this config change can't be applied in immediate mode", not with a mode. The
// applier reads it as a reboot requirement, so the hooks roll the machine out rather than failing, and a
// wrapped refusal is still recognised.
func TestApplyStatusOfATalosImmediateModeRefusal(t *testing.T) {
	g := NewWithT(t)

	refusal := grpcstatus.Error(grpccodes.InvalidArgument, "this config change can't be applied in immediate mode")

	for _, err := range []error{
		refusal,
		errors.Wrap(refusal, "applying configuration to Talos node \"10.0.0.5\""),
		errors.New("the machine configuration requires a reboot"),
	} {
		apply, ok := applyStatusFromError(err)
		g.Expect(ok).To(BeTrue())
		g.Expect(apply.RebootRequired).To(BeTrue())
		g.Expect(apply.NoChanges).To(BeFalse())
		g.Expect(apply.Details).NotTo(BeEmpty())
	}

	refusalStatus, ok := applyStatusFromError(refusal)
	g.Expect(ok).To(BeTrue())
	g.Expect(refusalStatus.Details).To(ContainSubstring("this config change can't be applied in immediate mode"))
}

// Only Talos' refusal of a change that needs a reboot is a reboot requirement: a configuration
// Talos rejects for another reason, a node that cannot be reached and an unrelated error stay
// errors, so the hooks do not turn a failed call into a decision about the machine.
func TestApplyStatusKeepsOtherApplyConfigurationErrorsAsErrors(t *testing.T) {
	g := NewWithT(t)

	for _, err := range []error{
		grpcstatus.Error(grpccodes.InvalidArgument, "the machine configuration is invalid: unknown key machine/swap"),
		grpcstatus.Error(grpccodes.Unavailable, "connection refused"),
		grpcstatus.Error(grpccodes.PermissionDenied, "the client certificate is not valid"),
		errors.New("context deadline exceeded while connecting to Talos node \"10.0.0.5\""),
	} {
		apply, ok := applyStatusFromError(err)
		g.Expect(ok).To(BeFalse())
		g.Expect(apply).To(Equal(ApplyStatus{}))
	}
}

// A node the applier cannot reach is an error for both the DryRun and the Apply.
func TestDryRunOfAnUnreachableNodeIsAnError(t *testing.T) {
	g := NewWithT(t)

	ctx, cancel := context.WithTimeout(context.Background(), DefaultRequestTimeout)
	defer cancel()

	apply, err := NewTalosApplier(nil).DryRun(ctx, "127.0.0.1:30000", []byte("version: v1alpha1\nmachine:\n  install: ghcr.io/siderolabs/installer:v1.12.12\n"))
	g.Expect(err).NotTo(BeNil())
	g.Expect(err.Error()).To(ContainSubstring("127.0.0.1:30000"))
	g.Expect(apply).To(Equal(ApplyStatus{}))
}

// fakePullStream and fakeInstallStream stand in for the response streams of the pull and the
// upgrade RPCs of a Talos node.
type fakePullStream struct {
	responses []*machineapi.ImageServicePullResponse
	err       error
}

func (s *fakePullStream) Recv() (*machineapi.ImageServicePullResponse, error) {
	if s.err != nil {
		return nil, s.err
	}

	if len(s.responses) == 0 {
		return nil, io.EOF
	}

	response := s.responses[0]
	s.responses = s.responses[1:]

	return response, nil
}

type fakeInstallStream struct {
	responses []*machineapi.LifecycleServiceUpgradeResponse
	err       error
}

func (s *fakeInstallStream) Recv() (*machineapi.LifecycleServiceUpgradeResponse, error) {
	if s.err != nil {
		return nil, s.err
	}

	if len(s.responses) == 0 {
		return nil, io.EOF
	}

	response := s.responses[0]
	s.responses = s.responses[1:]

	return response, nil
}

// TestPulledImageReturnsTheNameTheNodePulled checks that the installer the node installs is the
// image name the pull RPC answers with, not the reference the machine configuration names.
func TestPulledImageReturnsTheNameTheNodePulled(t *testing.T) {
	g := NewWithT(t)

	stream := &fakePullStream{responses: []*machineapi.ImageServicePullResponse{
		{Response: &machineapi.ImageServicePullResponse_PullProgress{PullProgress: &machineapi.ImageServicePullProgress{LayerId: "sha256:layer"}}},
		{Response: &machineapi.ImageServicePullResponse_Name{Name: "factory.talos.dev/installer/aaaaaaaa:v1.14.5"}},
	}}

	pulled, err := pulledImage(stream, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(pulled).To(Equal("factory.talos.dev/installer/aaaaaaaa:v1.14.5"))
}

// TestPulledImageFailsWhenThePullFails checks that a pull the node answers with an error, or one
// that ends without an image name, is an error: the hook must not install an installer the node
// never pulled.
func TestPulledImageFailsWhenThePullFails(t *testing.T) {
	g := NewWithT(t)

	_, err := pulledImage(&fakePullStream{err: errors.New("context deadline exceeded")}, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("pulling the Talos installer \"factory.talos.dev/installer/aaaaaaaa:v1.14.5\" on node \"10.0.0.1:30000\""))

	_, err = pulledImage(&fakePullStream{responses: []*machineapi.ImageServicePullResponse{
		{Response: &machineapi.ImageServicePullResponse_PullProgress{PullProgress: &machineapi.ImageServicePullProgress{LayerId: "sha256:layer"}}},
	}}, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("returned no image name"))
}

// TestInstallFinishedTreatsACleanStreamEndAsADoneInstall checks that the install of an installer is
// done only when the upgrade stream ends with no error and no failed exit code.
func TestInstallFinishedTreatsACleanStreamEndAsADoneInstall(t *testing.T) {
	g := NewWithT(t)

	stream := &fakeInstallStream{responses: []*machineapi.LifecycleServiceUpgradeResponse{
		{Progress: &machineapi.LifecycleServiceInstallProgress{Response: &machineapi.LifecycleServiceInstallProgress_Message{Message: "writing the image to the install partition"}}},
		{Progress: &machineapi.LifecycleServiceInstallProgress{Response: &machineapi.LifecycleServiceInstallProgress_ExitCode{ExitCode: 0}}},
	}}

	g.Expect(installFinished(stream, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")).To(BeNil())
}

// TestInstallFinishedFailsWhenTheInstallFails checks that neither a failed exit code nor a broken
// stream is read as a finished install: the node did not write the installer, so the hook has no
// reason to reboot it.
func TestInstallFinishedFailsWhenTheInstallFails(t *testing.T) {
	g := NewWithT(t)

	err := installFinished(&fakeInstallStream{responses: []*machineapi.LifecycleServiceUpgradeResponse{
		{Progress: &machineapi.LifecycleServiceInstallProgress{Response: &machineapi.LifecycleServiceInstallProgress_ExitCode{ExitCode: 1}}},
	}}, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("failed with exit code 1"))

	err = installFinished(&fakeInstallStream{err: errors.New("connection reset")}, "10.0.0.1:30000", "factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("installing the Talos image \"factory.talos.dev/installer/aaaaaaaa:v1.14.5\" on node \"10.0.0.1:30000\""))
}

// TestInstallerRequestsNameTheContainerdInstanceTalosInstallsFrom checks that the pull and the install
// of an installer name the containerd instance of the Talos node: the CRI driver against the system
// namespace. The containerd driver with the CRI namespace is the instance Talos v1.14 answers with
// "cannot use CRI namespace with containerd driver".
func TestInstallerRequestsNameTheContainerdInstanceTalosInstallsFrom(t *testing.T) {
	g := NewWithT(t)

	pull := installerPullRequest("factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(pull.ImageRef).To(Equal("factory.talos.dev/installer/aaaaaaaa:v1.14.5"))
	g.Expect(pull.Containerd).To(Equal(&common.ContainerdInstance{
		Driver:    common.ContainerDriver_CRI,
		Namespace: common.ContainerdNamespace_NS_SYSTEM,
	}))

	upgrade := installerUpgradeRequest("factory.talos.dev/installer/aaaaaaaa:v1.14.5")
	g.Expect(upgrade.Source.ImageName).To(Equal("factory.talos.dev/installer/aaaaaaaa:v1.14.5"))
	g.Expect(upgrade.Containerd).To(Equal(&common.ContainerdInstance{
		Driver:    common.ContainerDriver_CRI,
		Namespace: common.ContainerdNamespace_NS_SYSTEM,
	}))
}
