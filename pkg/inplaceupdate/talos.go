// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Talking to the Talos API of one machine. An applier is built per hook request from the
// talosconfig of the machine's cluster; only the install of a Talos installer outlives the request.
package inplaceupdate

import (
	"context"
	"io"
	"strings"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/resource/meta"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/pkg/errors"
	"github.com/siderolabs/talos/pkg/machinery/api/common"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	talosconfig "github.com/siderolabs/talos/pkg/machinery/client/config"
	"github.com/siderolabs/talos/pkg/machinery/resources/k8s"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// NodeStatus reports the Kubernetes components a node runs, read from its COSI resources. An empty
// image means the node does not report that component. Etcd is the etcd the node's kube-apiserver
// configuration points at.
type NodeStatus struct {
	APIServer         string
	ControllerManager string
	Scheduler         string
	Proxy             string
	Kubelet           string
	Etcd              []string
}

// hasKubernetes reports whether the node runs any Kubernetes component.
func (s NodeStatus) hasKubernetes() bool {
	return s.APIServer != "" || s.ControllerManager != "" || s.Scheduler != "" || s.Proxy != "" || s.Kubelet != ""
}

// hasControlPlane reports whether the node runs control-plane components. A worker Machine has
// neither control-plane component configurations nor etcd.
func (s NodeStatus) hasControlPlane() bool {
	return s.APIServer != "" || s.ControllerManager != "" || s.Scheduler != "" || len(s.Etcd) > 0
}

// TalosImage reports the Talos version a node runs and the Image Factory schematic the image it
// booted from. An empty Schematic means the node was not booted from an Image Factory image.
type TalosImage struct {
	Version   string
	Schematic string
}

// MachineState reports the Talos image a node runs and the stage of its boot process, which the
// runtime machine status of a node installing a Talos upgrade names.
type MachineState struct {
	Image TalosImage
	Stage runtime.MachineStage
}

// Upgrading reports whether the node is in the part of a Talos upgrade in which it must not be
// upgraded again: installing the new image, rebooting or booting.
func (s MachineState) Upgrading() bool {
	return s.Stage == runtime.MachineStageUpgrading || s.Stage == runtime.MachineStageRebooting || s.Stage == runtime.MachineStageBooting
}

// MachineState reads the Talos image a node runs and the stage of its boot process. A node that
// does not report a machine status is running one.
func (a *TalosApplier) MachineState(ctx context.Context, endpoint string) (MachineState, error) {
	client, err := a.nodeClient(ctx, endpoint)
	if err != nil {
		return MachineState{}, err
	}

	defer client.Close()

	image, err := talosImageOf(ctx, client, endpoint)
	if err != nil {
		return MachineState{}, err
	}

	stage, err := machineStageOf(ctx, client.COSI, endpoint)
	if err != nil {
		return MachineState{}, err
	}

	return MachineState{Image: image, Stage: stage}, nil
}

// Upgrade installs the Talos image the machine configuration names on the node: the node pulls the
// installer into the containerd instance it installs from, writes it to its install partition, and
// the install RPC does not boot it, so the hook reboots the node once the install ended.
func (a *TalosApplier) Upgrade(ctx context.Context, endpoint, image string) error {
	if image == "" {
		return errors.New("the machine configuration names no Talos installer")
	}

	client, err := a.nodeClient(ctx, endpoint)
	if err != nil {
		return err
	}

	defer client.Close()

	pull, err := client.ImageClient.Pull(talosclient.WithNode(ctx, endpoint), installerPullRequest(image))
	if err != nil {
		return errors.Wrapf(err, "pulling the Talos installer %q on node %q", image, endpoint)
	}

	source, err := pulledImage(pull, endpoint, image)
	if err != nil {
		return err
	}

	upgrade, err := client.LifecycleClient.Upgrade(talosclient.WithNode(ctx, endpoint), installerUpgradeRequest(source))
	if err != nil {
		return errors.Wrapf(err, "installing the Talos image %q on node %q", source, endpoint)
	}

	return installFinished(upgrade, endpoint, source)
}

// installerContainerdInstance returns the containerd instance of a Talos node an installer is pulled
// into and installed from: the system namespace of the node's own containerd, not the namespace of
// the Kubernetes containers.
func installerContainerdInstance() *common.ContainerdInstance {
	return &common.ContainerdInstance{
		Driver:    common.ContainerDriver_CRI,
		Namespace: common.ContainerdNamespace_NS_SYSTEM,
	}
}

// installerPullRequest asks a node to pull a Talos installer into its system containerd instance.
func installerPullRequest(image string) *machineapi.ImageServicePullRequest {
	return &machineapi.ImageServicePullRequest{
		Containerd: installerContainerdInstance(),
		ImageRef:   image,
	}
}

// installerUpgradeRequest asks a node to install an installer it pulled into its system containerd
// instance.
func installerUpgradeRequest(image string) *machineapi.LifecycleServiceUpgradeRequest {
	return &machineapi.LifecycleServiceUpgradeRequest{
		Containerd: installerContainerdInstance(),
		Source:     &machineapi.InstallArtifactsSource{ImageName: image},
	}
}

type pullStream interface {
	Recv() (*machineapi.ImageServicePullResponse, error)
}

type installStream interface {
	Recv() (*machineapi.LifecycleServiceUpgradeResponse, error)
}

// pulledImage returns the name the node pulled the installer under, which the install of that
// installer reads. A pull that ends without a name is an error, because the node then has no
// installer to install.
func pulledImage(stream pullStream, endpoint, image string) (string, error) {
	pulled := ""

	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if pulled == "" {
				return "", errors.Errorf("pulling the Talos installer %q on node %q returned no image name", image, endpoint)
			}

			return pulled, nil
		}

		if err != nil {
			return "", errors.Wrapf(err, "pulling the Talos installer %q on node %q", image, endpoint)
		}

		if name := response.GetName(); name != "" {
			pulled = name
		}
	}
}

// installFinished reads the install progress until the RPC ends. A failed exit code or any other
// error means the node did not install the image, which the hook may not treat as done.
func installFinished(stream installStream, endpoint, image string) error {
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return errors.Wrapf(err, "installing the Talos image %q on node %q", image, endpoint)
		}

		progress := response.GetProgress()
		if progress != nil && progress.GetExitCode() != 0 {
			return errors.Errorf("installing the Talos image %q on node %q failed with exit code %d: %s", image, endpoint, progress.GetExitCode(), progress.GetMessage())
		}
	}
}

// Reboot boots the node again.
func (a *TalosApplier) Reboot(ctx context.Context, endpoint string) error {
	client, err := a.nodeClient(ctx, endpoint)
	if err != nil {
		return err
	}

	defer client.Close()

	if err := client.Reboot(talosclient.WithNode(ctx, endpoint)); err != nil {
		return errors.Wrapf(err, "rebooting Talos node %q", endpoint)
	}

	return nil
}

// EtcdHealthy returns an error when the etcd member of the node does not answer or reports errors.
func (a *TalosApplier) EtcdHealthy(ctx context.Context, endpoint string) error {
	client, err := a.nodeClient(ctx, endpoint)
	if err != nil {
		return err
	}

	defer client.Close()

	response, err := client.EtcdStatus(talosclient.WithNode(ctx, endpoint))
	if err != nil {
		return errors.Wrapf(err, "reading the etcd status of Talos node %q", endpoint)
	}

	for _, message := range response.GetMessages() {
		if errs := message.GetMemberStatus().GetErrors(); len(errs) > 0 {
			return errors.Errorf("the etcd member of Talos node %q reports errors: %s", endpoint, strings.Join(errs, "; "))
		}
	}

	return nil
}

// nodeClient connects to a single node with the talosconfig of its cluster.
func (a *TalosApplier) nodeClient(ctx context.Context, endpoint string) (*talosclient.Client, error) {
	if endpoint == "" {
		return nil, errors.New("no Talos endpoint for the machine")
	}

	client, err := talosclient.New(ctx,
		talosclient.WithDefaultGRPCDialOptions(),
		talosclient.WithConfig(a.config),
		talosclient.WithEndpoints(endpoint),
	)
	if err != nil {
		return nil, errors.Wrapf(err, "connecting to Talos node %q", endpoint)
	}

	return client, nil
}

// machineStageOf reads the stage of the boot process a node reports. A node without a machine
// status resource is running.
func machineStageOf(ctx context.Context, reader state.CoreStateReader, endpoint string) (runtime.MachineStage, error) {
	status, err := safe.StateGetByID[*runtime.MachineStatus](talosclient.WithNode(ctx, endpoint), reader, runtime.MachineStatusID)
	if err != nil {
		if state.IsNotFoundError(err) {
			return runtime.MachineStageRunning, nil
		}

		return runtime.MachineStageUnknown, errors.Wrapf(err, "reading the machine status of Talos node %q", endpoint)
	}

	return status.TypedSpec().Stage, nil
}

// applyConfigurationRequest builds the Talos API request for a machine configuration. A configuration
// is applied in place only when Talos accepts it with mode ApplyConfigurationRequest_NO_REBOOT, so
// every request is a NO_REBOOT request and the DryRun flag distinguishes the check from the apply.
func applyConfigurationRequest(data []byte, dryRun bool) *machineapi.ApplyConfigurationRequest {
	return &machineapi.ApplyConfigurationRequest{
		Data:   data,
		Mode:   machineapi.ApplyConfigurationRequest_NO_REBOOT,
		DryRun: dryRun,
	}
}

// ApplyStatus is what a node reports about a configuration change.
type ApplyStatus struct {
	// NoChanges is true when the node already runs the configuration.
	NoChanges bool
	// RebootRequired is true when the node cannot apply the configuration with
	// mode NO_REBOOT.
	RebootRequired bool
	// Details is Talos' human-readable explanation of the mode it chose.
	Details string
}

// Applier talks to the Talos API of a single machine.
type Applier interface {
	// DryRun asks the node whether it accepts the configuration with mode NO_REBOOT.
	DryRun(ctx context.Context, endpoint string, config []byte) (ApplyStatus, error)
	// Apply sends the configuration to the node with mode NO_REBOOT.
	Apply(ctx context.Context, endpoint string, config []byte) error
	// NodeStatus reports the Kubernetes components the node runs.
	NodeStatus(ctx context.Context, endpoint string) (NodeStatus, error)
	// TalosImage reports the Talos version the node runs and the Image Factory schematic of the
	// image it booted from.
	TalosImage(ctx context.Context, endpoint string) (TalosImage, error)
	// MachineState reports the Talos image the node runs and the stage of its boot process.
	MachineState(ctx context.Context, endpoint string) (MachineState, error)
	// Upgrade installs the Talos image the node's machine configuration names.
	Upgrade(ctx context.Context, endpoint, image string) error
	// Reboot boots the node again.
	Reboot(ctx context.Context, endpoint string) error
	// EtcdHealthy returns an error when the etcd member of the node does not answer or reports
	// errors.
	EtcdHealthy(ctx context.Context, endpoint string) error
	// BootstrapManifests returns every manifest object Talos applies to the node's Kubernetes
	// cluster, extra and inline manifests included, as Talos stores them in its COSI state. An error
	// wrapping errBootstrapManifestsIncomplete means the node does not hold all of them yet.
	BootstrapManifests(ctx context.Context, endpoint string) ([]*unstructured.Unstructured, error)
}

// TalosApplier talks to real Talos nodes. The node reports whether it already runs the
// configuration, so the applier keeps no state between hook requests.
type TalosApplier struct {
	config *talosconfig.Config
}

// NewTalosApplier creates an applier for the talosconfig of one cluster.
func NewTalosApplier(config *talosconfig.Config) *TalosApplier {
	return &TalosApplier{
		config: config,
	}
}

func (a *TalosApplier) DryRun(ctx context.Context, endpoint string, config []byte) (ApplyStatus, error) {
	return a.request(ctx, endpoint, config, true)
}

func (a *TalosApplier) Apply(ctx context.Context, endpoint string, config []byte) error {
	status, err := a.request(ctx, endpoint, config, false)
	if err != nil {
		return err
	}

	if status.RebootRequired {
		return errors.Errorf("node %q needs a reboot to apply the configuration: %s", endpoint, status.Details)
	}

	return nil
}

// NodeStatus reads the images of the control-plane components from the COSI state of the node. The
// final- resources are the configurations Talos renders for the running pods, so they are preferred
// and the plain resources are the fallback. A component the node does not report stays empty.
func (a *TalosApplier) NodeStatus(ctx context.Context, endpoint string) (NodeStatus, error) {
	if endpoint == "" {
		return NodeStatus{}, errors.New("no Talos endpoint for the machine")
	}

	client, err := talosclient.New(ctx,
		talosclient.WithDefaultGRPCDialOptions(),
		talosclient.WithConfig(a.config),
		talosclient.WithEndpoints(endpoint),
	)
	if err != nil {
		return NodeStatus{}, errors.Wrapf(err, "connecting to Talos node %q", endpoint)
	}

	defer client.Close()

	return nodeStatusOf(ctx, client.COSI, endpoint)
}

// TalosImage reads the Talos version the node runs and the Image Factory schematic its image was
// built from. A node that was not booted from an Image Factory image has no schematic resource.
func (a *TalosApplier) TalosImage(ctx context.Context, endpoint string) (TalosImage, error) {
	client, err := a.nodeClient(ctx, endpoint)
	if err != nil {
		return TalosImage{}, err
	}

	defer client.Close()

	return talosImageOf(ctx, client, endpoint)
}

// talosImageOf reads the Talos version a node runs and the Image Factory schematic its image was
// built from.
func talosImageOf(ctx context.Context, client *talosclient.Client, endpoint string) (TalosImage, error) {
	response, err := client.Version(talosclient.WithNode(ctx, endpoint))
	if err != nil {
		return TalosImage{}, errors.Wrapf(err, "reading the Talos version of node %q", endpoint)
	}

	image := TalosImage{}

	for _, message := range response.GetMessages() {
		if version := message.GetVersion(); version != nil {
			image.Version = version.GetTag()
		}
	}

	schematic, err := imageFactorySchematicOf(ctx, client.COSI, endpoint)
	if err != nil {
		return TalosImage{}, err
	}

	image.Schematic = schematic

	return image, nil
}

// errBootstrapManifestsIncomplete reports a node whose COSI state lacks a manifest of its machine
// configuration.
var errBootstrapManifestsIncomplete = errors.New("the node does not hold every manifest of its machine configuration")

// BootstrapManifests reads the manifests Talos keeps for the Kubernetes cluster.
func (a *TalosApplier) BootstrapManifests(ctx context.Context, endpoint string) ([]*unstructured.Unstructured, error) {
	if endpoint == "" {
		return nil, errors.New("no Talos endpoint for the machine")
	}

	client, err := talosclient.New(ctx,
		talosclient.WithDefaultGRPCDialOptions(),
		talosclient.WithConfig(a.config),
		talosclient.WithEndpoints(endpoint),
	)
	if err != nil {
		return nil, errors.Wrapf(err, "connecting to Talos node %q", endpoint)
	}

	defer client.Close()

	return bootstrapManifestsOf(talosclient.WithNode(ctx, endpoint), client.COSI)
}

// bootstrapManifestsOf reads the objects of every Manifest resource of a node, and fails unless
// there is one for each extra and inline manifest of its ExtraManifestsConfig. Talos removes all of
// those Manifests while ExtraManifestsConfig is missing, for a moment after a configuration change,
// and writes a URL manifest only once its download succeeds.
func bootstrapManifestsOf(ctx context.Context, reader state.CoreStateReader) ([]*unstructured.Unstructured, error) {
	config, err := safe.StateGet[*k8s.ExtraManifestsConfig](ctx, reader, k8s.NewExtraManifestsConfig().Metadata())
	if err != nil {
		if state.IsNotFoundError(err) {
			return nil, errors.Wrap(errBootstrapManifestsIncomplete, "the node has no extra manifests configuration")
		}

		return nil, errors.Wrap(err, "reading the extra manifests configuration")
	}

	list, err := safe.StateList[*k8s.Manifest](ctx, reader, resource.NewMetadata(k8s.ControlPlaneNamespaceName, k8s.ManifestType, "", resource.VersionUndefined))
	if err != nil {
		return nil, errors.Wrap(err, "listing the bootstrap manifests")
	}

	present := map[resource.ID]struct{}{}
	objects := []*unstructured.Unstructured{}

	for manifest := range list.All() {
		present[manifest.Metadata().ID()] = struct{}{}

		for _, item := range manifest.TypedSpec().Items {
			objects = append(objects, &unstructured.Unstructured{Object: item.Object})
		}
	}

	for _, extra := range config.TypedSpec().ExtraManifests {
		// Talos's ExtraManifestController names the Manifest of an entry <priority>-<name>.
		id := extra.Priority + "-" + extra.Name

		if _, ok := present[id]; !ok {
			return nil, errors.Wrapf(errBootstrapManifestsIncomplete, "manifest %q is missing", id)
		}
	}

	return objects, nil
}

// nodeStatusOf reads one node's Kubernetes components from its COSI state. The reads are addressed
// to that single node with client.WithNode, which multiplexes client-side.
func nodeStatusOf(ctx context.Context, reader state.CoreStateReader, endpoint string) (NodeStatus, error) {
	nodeCtx := talosclient.WithNode(ctx, endpoint)
	status := NodeStatus{}

	apiserver, err := componentConfig[*k8s.APIServerConfig](nodeCtx, reader, k8s.FinalAPIServerConfigID, k8s.APIServerConfigID)
	if err != nil {
		return NodeStatus{}, errors.Wrapf(err, "reading the kube-apiserver configuration of Talos node %q", endpoint)
	}

	if apiserver != nil {
		status.APIServer = apiserver.TypedSpec().Image
		status.Etcd = apiserver.TypedSpec().EtcdServers
	}

	controllerManager, err := componentConfig[*k8s.ControllerManagerConfig](nodeCtx, reader, k8s.FinalControllerManagerConfigID, k8s.ControllerManagerConfigID)
	if err != nil {
		return NodeStatus{}, errors.Wrapf(err, "reading the kube-controller-manager configuration of Talos node %q", endpoint)
	}

	if controllerManager != nil {
		status.ControllerManager = controllerManager.TypedSpec().Image
	}

	scheduler, err := componentConfig[*k8s.SchedulerConfig](nodeCtx, reader, k8s.FinalSchedulerConfigID, k8s.SchedulerConfigID)
	if err != nil {
		return NodeStatus{}, errors.Wrapf(err, "reading the kube-scheduler configuration of Talos node %q", endpoint)
	}

	if scheduler != nil {
		status.Scheduler = scheduler.TypedSpec().Image
	}

	manifests, err := safe.StateGetByID[*k8s.BootstrapManifestsConfig](nodeCtx, reader, k8s.BootstrapManifestsConfigID)
	if err != nil && !state.IsNotFoundError(err) {
		return NodeStatus{}, errors.Wrapf(err, "reading the bootstrap manifests of Talos node %q", endpoint)
	}

	if manifests != nil {
		status.Proxy = manifests.TypedSpec().ProxyImage
	}

	kubelet, err := safe.StateGetByID[*k8s.KubeletSpec](nodeCtx, reader, k8s.KubeletID)
	if err != nil && !state.IsNotFoundError(err) {
		return NodeStatus{}, errors.Wrapf(err, "reading the kubelet specification of Talos node %q", endpoint)
	}

	if kubelet != nil {
		status.Kubelet = kubelet.TypedSpec().Image
	}

	return status, nil
}

// imageFactorySchematicOf reads the Image Factory schematic a node was booted from. The resource
// is absent on a node that booted from an image Image Factory did not build, which is not an
// error: the node has no schematic.
func imageFactorySchematicOf(ctx context.Context, reader state.CoreStateReader, endpoint string) (string, error) {
	schematic, err := safe.StateGetByID[*runtime.ImageFactorySchematic](talosclient.WithNode(ctx, endpoint), reader, runtime.ImageFactorySchematicID)
	if err != nil {
		if state.IsNotFoundError(err) {
			return "", nil
		}

		return "", errors.Wrapf(err, "reading the Image Factory schematic of Talos node %q", endpoint)
	}

	return schematic.TypedSpec().SchematicID, nil
}

// componentConfig reads the COSI resource holding the configuration of one control-plane component
// of a node, falling back from the final- resource to the plain one. No resource at all means the
// node does not run that component; every other read error is returned, because reading a failed
// read as "no control plane" would skip the staged Kubernetes update.
func componentConfig[T meta.ResourceWithRD](ctx context.Context, reader state.CoreStateReader, finalID, plainID resource.ID) (T, error) {
	config, err := safe.StateGetByID[T](ctx, reader, finalID)
	if err == nil {
		return config, nil
	}

	if state.IsNotFoundError(err) {
		config, err = safe.StateGetByID[T](ctx, reader, plainID)
		if err != nil && !state.IsNotFoundError(err) {
			return config, err
		}

		return config, nil
	}

	return config, err
}

// applyStatusFromError classifies a failed ApplyConfiguration call. A node that cannot apply a
// change without booting answers with gRPC status InvalidArgument and a message about immediate
// node that cannot be reached, or a configuration Talos rejects for another reason, stays an error.
func applyStatusFromError(err error) (ApplyStatus, bool) {
	message := err.Error()

	if grpcstatus.Code(err) == grpccodes.InvalidArgument && strings.Contains(strings.ToLower(message), "immediate mode") {
		return ApplyStatus{RebootRequired: true, Details: message}, true
	}

	if strings.Contains(strings.ToLower(message), "reboot") {
		return ApplyStatus{RebootRequired: true, Details: message}, true
	}

	return ApplyStatus{}, false
}

func (a *TalosApplier) request(ctx context.Context, endpoint string, config []byte, dryRun bool) (ApplyStatus, error) {
	if endpoint == "" {
		return ApplyStatus{}, errors.New("no Talos endpoint for the machine")
	}

	client, err := talosclient.New(ctx,
		talosclient.WithDefaultGRPCDialOptions(),
		talosclient.WithConfig(a.config),
		talosclient.WithEndpoints(endpoint),
	)
	if err != nil {
		return ApplyStatus{}, errors.Wrapf(err, "connecting to Talos node %q", endpoint)
	}

	defer client.Close()

	response, err := client.ApplyConfiguration(talosclient.WithNodes(ctx, endpoint), applyConfigurationRequest(config, dryRun))
	if err != nil {
		if refusal, ok := applyStatusFromError(err); ok {
			return refusal, nil
		}

		return ApplyStatus{}, errors.Wrapf(err, "applying configuration to Talos node %q", endpoint)
	}

	status := ApplyStatus{}

	for _, message := range response.GetMessages() {
		status.Details = message.ModeDetails

		if message.Mode != machineapi.ApplyConfigurationRequest_NO_REBOOT {
			status.RebootRequired = true
		}

		if strings.Contains(strings.ToLower(message.ModeDetails), "no changes") {
			status.NoChanges = true
		}

		for _, warning := range message.Warnings {
			if strings.Contains(strings.ToLower(warning), "reboot") {
				status.RebootRequired = true
			}
		}
	}

	return status, nil
}
