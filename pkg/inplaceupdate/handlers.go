// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package inplaceupdate serves the in-place update hooks of the Talos control-plane provider.
//
// CanUpdateMachine and UpdateMachine handle one Machine, CanUpdateMachineSet the worker
// Machines of a MachineDeployment. A TalosConfig change is handled in place only when Talos
// applies it with mode ApplyConfigurationRequest_NO_REBOOT after a DryRun; a Kubernetes
// version change is staged one component at a time. Everything else gets no patch, so
// Cluster API rolls the machine out.
package inplaceupdate

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-bootstrap-provider-talos/pkg/machineconfig"
	talosconfig "github.com/siderolabs/talos/pkg/machinery/client/config"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	"sigs.k8s.io/cluster-api/util/secret"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultRetryAfterSeconds is how long a hook asks Cluster API to wait before it calls
	// UpdateMachine on the same machine again.
	DefaultRetryAfterSeconds = 10

	// DefaultRequestTimeout is the Talos call budget of a hook request without a deadline of its
	// own, kept below the timeout Cluster API uses for the hook registration.
	DefaultRequestTimeout = time.Duration(runtimehooksv1.DefaultHandlersTimeoutSeconds-1) * time.Second

	// answerMargin is the time a request keeps free to write its answer.
	answerMargin = time.Second

	// talosConfigSecretName is the suffix of the secret holding a cluster's talosconfig.
	talosConfigSecretName = "-talosconfig"

	// talosConfigSecretKey is the key the talosconfig is written under in that secret.
	talosConfigSecretKey = "talosconfig"
)

// rebootRequiredConfigPaths are the machine configuration keys of the cluster identity, which a
// node cannot change while it is a member; every other change is decided by the DryRun. The
// machine install settings are not among them: Talos reads them only when it installs, and on
// systemd-boot it ignores extraKernelArgs, which the Image Factory schematic of the installer sets.
var rebootRequiredConfigPaths = []string{
	"/cluster/id",
	"/cluster/secret",
	"/cluster/token",
}

// Handler answers the in-place update hooks for the Talos machines of the clusters the manager
// manages.
type Handler struct {
	log            logr.Logger
	timeout        time.Duration
	metadata       MetadataReader
	manifestSyncer ManifestSyncer

	// nodeDrainer cordons and drains a node before the hook reboots it to boot the installer it
	// installed, and uncordons it once the node runs that installer.
	nodeDrainer NodeDrainer

	// newApplier builds the applier that talks to a machine with the talosconfig of its cluster.
	newApplier func(clusterName string, config *talosconfig.Config) Applier

	// talosEndpoint returns the address to use as a Talos API endpoint, and false if the address
	// cannot be one. The manager that serves the hooks sets it.
	talosEndpoint func(address string) (string, bool)

	// installs are the running installs of a Talos installer, by installKey.
	installs   map[string]*installJob
	installsMu sync.Mutex
}

// NewHandler builds the in-place update hooks for the machines of the clusters the manager
// manages. client is the manager's client of the management cluster, talosEndpoint decides which
// Machine address the hooks reach a node's Talos API at.
func NewHandler(client client.Client, log logr.Logger, talosEndpoint func(address string) (string, bool)) *Handler {
	return newHandler(NewKubeMetadataReader(client), log, DefaultRequestTimeout, nil, talosEndpoint)
}

// newHandler builds a handler with a given metadata reader, applier factory and Talos API endpoint rule.
func newHandler(metadata MetadataReader, log logr.Logger, timeout time.Duration, applierFor func(clusterName string, config *talosconfig.Config) Applier, talosEndpoint func(address string) (string, bool)) *Handler {
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}

	if applierFor == nil {
		applierFor = func(_ string, config *talosconfig.Config) Applier {
			return NewTalosApplier(config)
		}
	}

	return &Handler{
		log:            log,
		timeout:        timeout,
		metadata:       metadata,
		manifestSyncer: NewKubeManifestSyncer(log),
		nodeDrainer:    NewKubeNodeDrainer(log),
		newApplier:     applierFor,
		talosEndpoint:  talosEndpoint,
		installs:       map[string]*installJob{},
	}
}

// requestContext bounds the work of one hook request so the hook answers within the timeout
// Cluster API calls it with.
func (h *Handler) requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := h.timeout

	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline) - answerMargin
	}

	return context.WithTimeout(ctx, timeout)
}

// CanUpdateMachine answers the CanUpdateMachine hook. It returns a patch only when the whole
// change is a machine configuration change that Talos applies with mode NO_REBOOT after a DryRun.
func (h *Handler) CanUpdateMachine(ctx context.Context, req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
	resp.Status = runtimehooksv1.ResponseStatusSuccess

	if err := h.canUpdateMachine(ctx, req, resp); err != nil {
		h.log.Info("the CanUpdateMachine hook failed", "machine", req.Current.Machine.Name, "error", err.Error())
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()
	}
}

func (h *Handler) canUpdateMachine(ctx context.Context, req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) error {
	machine := req.Current.Machine.Name

	// A refusal answers with Success and no patch, so Cluster API rolls the Machine out.
	refuse := func(reason string) error {
		h.log.Info("machine cannot be updated in place", "machine", machine, "reason", reason)

		return nil
	}

	if req.Current.Machine.Spec.Version != req.Desired.Machine.Spec.Version && !inPlaceKubernetesVersionUpgrade(req.Current.Machine.Spec.Version, req.Desired.Machine.Spec.Version) {
		return refuse("the Kubernetes version changes")
	}

	if !equalJSON(req.Current.Machine.Spec.InfrastructureRef, req.Desired.Machine.Spec.InfrastructureRef) {
		return refuse("the infrastructure machine reference changes")
	}

	// Machine.Spec.Bootstrap is not compared: the Machine controller writes spec.bootstrap from the
	// bootstrap config status, so it differs for every control-plane Machine. Cluster API zeroes the
	// bootstrap spec before comparing Machine specs.
	infrastructure, infrastructureReason, err := infrastructurePatch(req.Current.InfrastructureMachine, req.Desired.InfrastructureMachine)
	if err != nil {
		return err
	}

	if infrastructureReason != "" {
		return refuse(infrastructureReason)
	}

	ctx, cancel := h.requestContext(ctx)
	defer cancel()

	plan, err := h.planInPlaceUpdate(ctx, req.Current.BootstrapConfig, req.Desired.BootstrapConfig, req.Current.Machine, req.Desired.Machine)
	if err != nil {
		return err
	}

	if plan.reason != "" {
		return refuse(plan.reason)
	}

	if plan.unchanged {
		if len(infrastructure) == 0 {
			return refuse(unchangedConfigReason)
		}

		// Only the image the host was provisioned from changes, so the node has nothing to apply.
		resp.InfrastructureMachinePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     infrastructure,
		}

		h.log.Info("machine can be updated in place", "machine", machine, "operations", 0, "version", req.Desired.Machine.Spec.Version)

		return nil
	}

	endpoint, applier, err := h.node(ctx, req.Desired.Machine)
	if err != nil {
		return err
	}

	config := plan.config

	// A Kubernetes version change is patched on the Machine and staged into the machine
	// configuration component by component, so the DryRun below covers both.
	if plan.versionChange {
		status, err := applier.NodeStatus(ctx, endpoint)
		if err != nil {
			return err
		}

		// A worker Machine is planned by CanUpdateMachineSet, so a node without control-plane
		// components gets no patch here.
		if !status.hasControlPlane() {
			return refuse("the machine runs no control-plane components")
		}

		config, err = stagedKubernetesConfig(config, status, req.Desired.Machine.Spec.Version)
		if err != nil {
			return err
		}
	}

	// Only a change the node accepts with mode NO_REBOOT after a DryRun is handled in place.
	reason, err := h.dryRunReason(ctx, applier, endpoint, config)
	if err != nil {
		return err
	}

	if reason != "" {
		return refuse(reason)
	}

	if plan.versionChange {
		patch, err := jsonPatch([]jsonPatchOp{{Op: "replace", Path: "/spec/version", Value: req.Desired.Machine.Spec.Version}})
		if err != nil {
			return err
		}

		resp.MachinePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     patch,
		}
	}

	// A spec change that renders the configuration the node already has is still patched: without
	// it Cluster API rolls the Machine out, which reprovisions it.
	specChanged, err := configSpecChanged(req.Current.BootstrapConfig, req.Desired.BootstrapConfig)
	if err != nil {
		return err
	}

	if len(plan.ops) > 0 || specChanged {
		patch, err := configPatch(req.Current.BootstrapConfig, req.Desired.BootstrapConfig)
		if err != nil {
			return err
		}

		resp.BootstrapConfigPatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     patch,
		}
	}

	if len(infrastructure) > 0 {
		resp.InfrastructureMachinePatch = runtimehooksv1.Patch{
			PatchType: runtimehooksv1.JSONPatchType,
			Patch:     infrastructure,
		}
	}

	h.log.Info("machine can be updated in place", "machine", machine, "endpoint", endpoint, "operations", len(plan.ops), "version", req.Desired.Machine.Spec.Version)

	return nil
}

// UpdateMachine applies the machine configuration with mode NO_REBOOT. It is idempotent: a call
// on a node that already has the configuration reports the update as completed. A node running
// Kubernetes components is upgraded one component at a time and the update completes only when all
// of them are at the Machine's version. When the machine configuration names a Talos installer the
// node does not run, the node installs it and boots it; the update stays in progress until the node
// runs that image.
func (h *Handler) UpdateMachine(ctx context.Context, req *runtimehooksv1.UpdateMachineRequest, resp *runtimehooksv1.UpdateMachineResponse) {
	resp.Status = runtimehooksv1.ResponseStatusSuccess

	if err := h.updateMachine(ctx, req, resp); err != nil {
		h.log.Info("the UpdateMachine hook failed", "machine", req.Desired.Machine.Name, "error", err.Error())
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = err.Error()
	}
}

func (h *Handler) updateMachine(ctx context.Context, req *runtimehooksv1.UpdateMachineRequest, resp *runtimehooksv1.UpdateMachineResponse) error {
	machine := req.Desired.Machine.Name

	// CanUpdateMachine rendered this configuration, so the render is reused; a failure here is a
	// real error, not a reason to roll the machine out.
	spec, err := talosConfigSpec(req.Desired.BootstrapConfig)
	if err != nil {
		return err
	}

	ctx, cancel := h.requestContext(ctx)
	defer cancel()

	config, metadataPending, err := h.renderMachineConfig(ctx, spec, req.Desired.Machine)
	if err != nil {
		return err
	}

	// metadataFrom is set but the metadata secret the infrastructure provider writes after the
	// bootstrap data does not exist yet, so the rendered configuration lacks the strategic patches
	// its templates read. The update stays in progress until the metadata is there.
	if metadataPending {
		h.log.Info("the metadata of the machine configuration is not available yet, so the machine configuration is not applied", "machine", machine, "retryAfterSeconds", DefaultRetryAfterSeconds)
		resp.RetryAfterSeconds = DefaultRetryAfterSeconds

		return nil
	}

	endpoint, applier, err := h.node(ctx, req.Desired.Machine)
	if err != nil {
		return err
	}

	status, err := applier.NodeStatus(ctx, endpoint)
	if err != nil {
		// A node booting the installer it installed cannot be reached for a while.
		if installer, installerErr := installerImage(config); installerErr == nil && installer != "" && nodeUnreachable(err) {
			h.log.Info("the machine does not answer while its installer update is in progress", "machine", machine, "endpoint", endpoint, "error", err.Error(), "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("machine %q is booting the Talos installer of its machine configuration", machine)

			return nil
		}

		return err
	}

	// A node running Kubernetes components is upgraded one component at a time, in the order
	// upgradeComponents defines; a node with no Kubernetes component gets the plain configuration.
	target := req.Desired.Machine.Spec.Version
	staged := target != "" && status.hasKubernetes()

	if staged {
		config, err = stagedKubernetesConfig(config, status, target)
		if err != nil {
			return err
		}
	}

	// The machine configuration names the Talos image the node installs. CanUpdateMachine accepted the
	// change because it is an in-place Talos upgrade, so the node applies the configuration, installs
	// the image it names and boots it. The hook reads the state of the node rather than anything it
	// remembered from an earlier call.
	installer, err := installerImage(config)
	if err != nil {
		return err
	}

	// upgrading is true while the node has to install the installer its machine configuration names.
	upgrading := false

	if installer != "" {
		state, err := applier.MachineState(ctx, endpoint)
		if err != nil {
			h.log.Info("the Talos state of the machine cannot be read, so its installer update stays in progress", "machine", machine, "endpoint", endpoint, "error", err.Error(), "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds

			return nil
		}

		decision, err := decideUpgrade(state.Image, parseInstaller(installer))
		if err != nil {
			return errors.Wrapf(err, "deciding the Talos installer of %q", machine)
		}

		if !decision.InPlace && !nodeRunsInstaller(state.Image, installer) {
			return errors.Errorf("Talos needs a reboot to apply the installer of machine %q: %s", machine, decision.Reason)
		}

		if state.Upgrading() {
			if decision.InPlace {
				h.log.Info("the machine is installing the Talos installer of its machine configuration", "machine", machine, "endpoint", endpoint, "stage", state.Stage, "retryAfterSeconds", DefaultRetryAfterSeconds)
				resp.Message = fmt.Sprintf("machine %q is installing the Talos installer of its machine configuration", machine)
			} else {
				h.log.Info("the machine runs the Talos installer of its machine configuration but has not finished booting", "machine", machine, "endpoint", endpoint, "stage", state.Stage, "retryAfterSeconds", DefaultRetryAfterSeconds)
				resp.Message = fmt.Sprintf("machine %q is booting the Talos installer of its machine configuration", machine)
			}

			resp.RetryAfterSeconds = DefaultRetryAfterSeconds

			return nil
		}

		upgrading = decision.InPlace
	}

	// The installer the node installs is not a change Talos applies live, so while the node still runs
	// the old image the DryRun decides the configuration without it.
	dryRunConfig := config

	if upgrading {
		dryRunConfig, err = withInstaller(config, "")
		if err != nil {
			return err
		}
	}

	dryRun, err := applier.DryRun(ctx, endpoint, dryRunConfig)
	if err != nil {
		return err
	}

	if dryRun.NoChanges && (!staged || componentsAtTarget(status, target)) && !upgrading {
		// Talos reports the configuration applied before the rebooted kubelet, etcd member and
		// static pods are back; reporting the update done then lets the next control-plane
		// Machine leave while this one still serves nothing.
		reason, err := h.notInService(ctx, req.Desired.Machine, endpoint, applier, status.hasControlPlane())
		if err != nil {
			return err
		}

		if reason != "" {
			h.log.Info("the machine is not back in service yet", "machine", machine, "endpoint", endpoint, "reason", reason, "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("machine %q waits to be back in service: %s", machine, reason)

			return nil
		}

		// The kube-proxy DaemonSet and the CoreDNS deployment live in the workload cluster, so a
		// control-plane Machine is finished only after the bootstrap manifests of the new version
		// are synced to it.
		if staged && status.hasControlPlane() {
			retryAfter, done, err := h.syncManifests(ctx, req.Desired.Machine, spec.TalosVersion, endpoint, target, applier)
			if err != nil {
				return err
			}

			if !done {
				resp.RetryAfterSeconds = retryAfter
				resp.Message = fmt.Sprintf("the bootstrap manifests for Kubernetes %q are not reconciled yet", target)

				return nil
			}
		}

		h.log.Info("machine configuration is already applied", "machine", machine, "endpoint", endpoint)

		if installer != "" {
			// The machine runs the installer its machine configuration names, so the reboot the hook
			// asked for is over and the node can take workload again.
			if err := h.uncordonNode(ctx, req.Desired.Machine); err != nil {
				return errors.Wrapf(err, "uncordoning machine %q after its Talos upgrade", machine)
			}
		}

		return nil
	}

	if dryRun.RebootRequired {
		return fmt.Errorf("Talos needs a reboot to apply the machine configuration of machine %q: %s", machine, dryRun.Details)
	}

	hooks, err := h.preUpdateHooks(ctx, req.Desired.Machine)
	if err != nil {
		return err
	}

	if len(hooks) > 0 {
		started, err := updateStarted(ctx, applier, endpoint, config, status, target, staged, upgrading)
		if err != nil {
			return err
		}

		if !started {
			h.log.Info("the in-place update of the machine is held by its pre-update hooks", "machine", machine, "hooks", hooks, "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("the in-place update of machine %q is held by its annotations %s", machine, strings.Join(hooks, ", "))

			return nil
		}
	}

	if err := applier.Apply(ctx, endpoint, config); err != nil {
		return err
	}

	if upgrading {
		// Talos boots the installer it installs only when the node reboots, and it neither cordons
		// nor drains a node it reboots, so the hook moves the workload of the node off it before the
		// install starts: a reboot would otherwise stop the pods of the node without scheduling them
		// on its peers.
		drained, err := h.drainNode(ctx, req.Desired.Machine)
		if err != nil {
			return errors.Wrapf(err, "draining machine %q before it boots its Talos installer", machine)
		}

		if !drained {
			h.log.Info("the machine is still draining before it boots its Talos installer", "machine", machine, "endpoint", endpoint, "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("machine %q is draining before it boots the Talos installer of its machine configuration", machine)

			return nil
		}

		// The node leaves etcd while it reboots, so a control-plane node reboots only while the etcd
		// members of its peers are healthy.
		if status.hasControlPlane() {
			if reason := h.unhealthyEtcdPeer(ctx, req.Desired.Machine, applier); reason != "" {
				h.log.Info("the etcd members of the control-plane peers of the machine are not healthy, so it is not rebooted", "machine", machine, "endpoint", endpoint, "reason", reason, "retryAfterSeconds", DefaultRetryAfterSeconds)
				resp.RetryAfterSeconds = DefaultRetryAfterSeconds
				resp.Message = fmt.Sprintf("machine %q waits for the etcd members of its control-plane peers to be healthy: %s", machine, reason)

				return nil
			}
		}

		installed, err := h.install(applier, req.Desired.Machine, endpoint, installer)
		if err != nil && !installInProgress(err) {
			return errors.Wrapf(err, "installing the Talos image machine %q names", machine)
		}

		if err != nil || !installed {
			h.log.Info("the machine is installing the Talos installer of its machine configuration", "machine", machine, "endpoint", endpoint, "installer", installer, "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("machine %q is installing the Talos installer of its machine configuration", machine)

			return nil
		}

		// The install writes the installer to the install partition without booting it, so the hook
		// reboots the node itself, and only when the node is neither already booting the installer
		// it installed nor unreachable, where a reboot boots the image it already runs.
		state, err := applier.MachineState(ctx, endpoint)
		if err != nil {
			h.log.Info("the machine does not answer after the Talos install it finished", "machine", machine, "endpoint", endpoint, "error", err.Error(), "retryAfterSeconds", DefaultRetryAfterSeconds)
			resp.RetryAfterSeconds = DefaultRetryAfterSeconds
			resp.Message = fmt.Sprintf("machine %q is booting the Talos installer of its machine configuration", machine)

			return nil
		}

		if !state.Upgrading() {
			if err := applier.Reboot(ctx, endpoint); err != nil {
				return errors.Wrapf(err, "rebooting machine %q after the Talos upgrade", machine)
			}
		}
	}

	resp.RetryAfterSeconds = DefaultRetryAfterSeconds

	if staged {
		h.log.Info("machine configuration applied in place", "machine", machine, "endpoint", endpoint, "component", firstComponentNotAtTarget(status, target))
	} else {
		h.log.Info("machine configuration applied in place", "machine", machine, "endpoint", endpoint)
	}

	if upgrading {
		h.log.Info("the Talos upgrade of the machine was started", "machine", machine, "endpoint", endpoint, "installer", installer)
	}

	return nil
}

// unhealthyEtcdPeer returns why the etcd member of a control-plane peer of a machine is not
// healthy, or an empty string when all of them are.
func (h *Handler) unhealthyEtcdPeer(ctx context.Context, machine clusterv1.Machine, applier Applier) string {
	reader, ok := h.metadata.(ControlPlaneMachineReader)
	if !ok {
		return ""
	}

	machines, err := reader.ControlPlaneMachines(ctx, machine.Namespace, machine.Spec.ClusterName)
	if err != nil {
		return err.Error()
	}

	for _, peer := range machines {
		if peer.Name == machine.Name {
			continue
		}

		address, err := h.machineAddress(ctx, peer)
		if err != nil {
			return err.Error()
		}

		if address == "" {
			return fmt.Sprintf("machine %q has no Talos endpoint", peer.Name)
		}

		if err := applier.EtcdHealthy(ctx, address); err != nil {
			return err.Error()
		}
	}

	return ""
}

// notInService reports why the node of a machine is not back in service, or an empty string when it
// is: its node is Ready and, on a control-plane node, its etcd member is healthy and its
// kube-apiserver, kube-controller-manager and kube-scheduler pods are Ready.
func (h *Handler) notInService(ctx context.Context, machine clusterv1.Machine, endpoint string, applier Applier, controlPlane bool) (string, error) {
	if controlPlane {
		if err := applier.EtcdHealthy(ctx, endpoint); err != nil {
			return err.Error(), nil
		}
	}

	kubeconfig, addresses, err := h.nodeDrainerArgs(ctx, machine)
	if err != nil {
		return "", err
	}

	return h.nodeDrainer.NotReady(ctx, kubeconfig, addresses, controlPlane)
}

// workloadClusterKubeconfig returns the kubeconfig Cluster API keeps for the workload cluster the
// machine belongs to.
func (h *Handler) workloadClusterKubeconfig(ctx context.Context, machine clusterv1.Machine) ([]byte, error) {
	name := secret.Name(machine.Spec.ClusterName, secret.Kubeconfig)

	data, err := h.metadata.Secret(ctx, machine.Namespace, name)
	if err != nil {
		return nil, err
	}

	if data == nil {
		return nil, errors.Errorf("the kubeconfig secret %q of cluster %q does not exist yet", name, machine.Spec.ClusterName)
	}

	kubeconfig, ok := data[secret.KubeconfigDataName]
	if !ok || len(kubeconfig) == 0 {
		return nil, errors.Errorf("the kubeconfig secret %q of cluster %q has no key %q", name, machine.Spec.ClusterName, secret.KubeconfigDataName)
	}

	return kubeconfig, nil
}

// drainNode cordons and drains the workload cluster node of a machine before the hook reboots it to
// boot the installer it installed. It reports false while the workload of the node has not moved.
func (h *Handler) drainNode(ctx context.Context, machine clusterv1.Machine) (bool, error) {
	kubeconfig, addresses, err := h.nodeDrainerArgs(ctx, machine)
	if err != nil {
		return false, err
	}

	return h.nodeDrainer.Drain(ctx, kubeconfig, addresses)
}

// uncordonNode lets the node of a machine take workload again after it booted the installer its
// machine configuration names.
func (h *Handler) uncordonNode(ctx context.Context, machine clusterv1.Machine) error {
	kubeconfig, addresses, err := h.nodeDrainerArgs(ctx, machine)
	if err != nil {
		return err
	}

	return h.nodeDrainer.Uncordon(ctx, kubeconfig, addresses)
}

// nodeDrainerArgs returns the kubeconfig of the workload cluster and the addresses the infrastructure
// provider reported for the machine, which identify its node in that cluster.
func (h *Handler) nodeDrainerArgs(ctx context.Context, machine clusterv1.Machine) ([]byte, []clusterv1.MachineAddress, error) {
	kubeconfig, err := h.workloadClusterKubeconfig(ctx, machine)
	if err != nil {
		return nil, nil, err
	}

	addresses, err := h.metadata.MachineAddresses(ctx, machine.Namespace, machine.Name)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "reading the addresses of machine %q", machine.Name)
	}

	return kubeconfig, addresses, nil
}

// syncManifests syncs the bootstrap manifests a node rendered for the target Kubernetes version to the
// workload cluster, once per cluster and version. It returns the retry delay and whether the Machine's
// update is complete.
//
// The decision is read from the control plane and the version recorded on it after the last sync, not
// from a previous hook call, so neither a provider restart nor a failed call skips the sync. The sync runs
// on the control-plane Machine whose peers are already at the target: the trigger updates one Machine at a
// time, so holding the first open until its peers catch up would stall the rollout. A peer that cannot be
// read keeps the update in progress.
func (h *Handler) syncManifests(ctx context.Context, machine clusterv1.Machine, talosVersion, endpoint, target string, applier Applier) (int32, bool, error) {
	if h.manifestSyncer == nil {
		return 0, true, nil
	}

	recorder, recorded := h.metadata.(ManifestSyncRecorder)

	if recorded {
		synced, err := recorder.SyncedManifestsVersion(ctx, machine.Namespace, machine.Spec.ClusterName)
		if err != nil {
			return 0, false, err
		}

		if synced == target {
			return 0, true, nil
		}
	}

	if reader, ok := h.metadata.(ControlPlaneMachineReader); ok {
		// A peer whose Kubernetes version cannot be read keeps the update in progress rather than
		// skipping a sync the control plane has not finished.
		retry := func(reason string) (int32, bool, error) {
			h.log.Info("the Kubernetes version of a control-plane machine cannot be read, so the bootstrap manifests are not synced yet", "machine", machine.Name, "version", target, "reason", reason)

			return DefaultRetryAfterSeconds, false, nil
		}

		machines, err := reader.ControlPlaneMachines(ctx, machine.Namespace, machine.Spec.ClusterName)
		if err != nil {
			return retry(err.Error())
		}

		for _, peer := range machines {
			if peer.Name == machine.Name {
				continue
			}

			address, err := h.machineAddress(ctx, peer)
			if err != nil || address == "" {
				return retry(fmt.Sprintf("the peer cannot be reached: %v", err))
			}

			status, err := applier.NodeStatus(ctx, address)
			if err != nil {
				return retry(err.Error())
			}

			if !componentsAtTarget(status, target) {
				h.log.Info("the bootstrap manifests are synced by the last control-plane Machine to reach the target Kubernetes version", "machine", machine.Name, "version", target)

				return 0, false, nil
			}
		}
	}

	// The workload cluster kubeconfig is the secret Cluster API names <cluster>-kubeconfig.
	kubeconfig, err := h.workloadClusterKubeconfig(ctx, machine)
	if err != nil {
		return 0, false, err
	}

	objects, err := applier.BootstrapManifests(ctx, endpoint)
	if err != nil {
		if errors.Is(err, errBootstrapManifestsIncomplete) {
			h.log.Info("the node does not hold all of its bootstrap manifests yet, so they are not synced", "machine", machine.Name, "version", target, "reason", err.Error(), "retryAfterSeconds", DefaultRetryAfterSeconds)

			return DefaultRetryAfterSeconds, false, nil
		}

		return 0, false, errors.Wrapf(err, "reading the bootstrap manifests of machine %q", machine.Name)
	}

	if err := h.manifestSyncer.SyncManifests(ctx, kubeconfig, objects, talosVersion); err != nil {
		if errors.Is(err, errManifestsNotReconciled) {
			h.log.Info("the synced bootstrap manifests are still reconciling in the workload cluster", "machine", machine.Name, "version", target)

			return DefaultRetryAfterSeconds, false, nil
		}

		return 0, false, err
	}

	if recorded {
		if err := recorder.RecordSyncedManifests(ctx, machine.Namespace, machine.Spec.ClusterName, target); err != nil {
			return 0, false, err
		}
	}

	h.log.Info("the bootstrap manifests were synced to the workload cluster", "cluster", machine.Spec.ClusterName, "version", target, "manifests", len(objects))

	return 0, true, nil
}

// rebootRequiredReason returns the first machine configuration path in the diff that Talos can only
// apply after a reboot.
func rebootRequiredReason(ops []jsonPatchOp) string {
	for _, op := range ops {
		for _, prefix := range rebootRequiredConfigPaths {
			if op.Path == prefix || strings.HasPrefix(op.Path, prefix+"/") {
				return fmt.Sprintf("the machine configuration change at %q needs a reboot", op.Path)
			}
		}
	}

	return ""
}

// installerUpgrade decides what the change of the installer of the desired machine configuration
// means for the machine: the installer the configuration names is compared with the Talos version
// and the Image Factory schematic the node of the machine reports.
func (h *Handler) installerUpgrade(ctx context.Context, config []byte, machine clusterv1.Machine) (upgrade, error) {
	reference, err := installerImage(config)
	if err != nil {
		return upgrade{}, err
	}

	desired := parseInstaller(reference)

	// Refused without the node. Every other refusal compares with what the node runs, so a node
	// that does not answer holds it up.
	if _, reason := desired.talosVersion(); reason != "" {
		return upgrade{Reason: reason}, nil
	}

	endpoint, applier, err := h.node(ctx, machine)
	if err != nil {
		return upgrade{}, err
	}

	node, err := applier.TalosImage(ctx, endpoint)
	if err != nil {
		return upgrade{}, err
	}

	return decideUpgrade(node, desired)
}

// inPlacePlan is what the pipeline the CanUpdate hooks share computes for a request.
// unchangedConfigReason refuses a change that is neither in the machine configuration nor in a
// provisioning-only infrastructure field, so it is somewhere the hooks cannot patch.
const unchangedConfigReason = "the machine configuration does not change"

// errMetadataPending is returned while the metadata secret a TalosConfig reads does not exist yet.
var errMetadataPending = errors.New("the metadata of the machine configuration is not available yet")

type inPlacePlan struct {
	// ops is the machine configuration diff between the current and the desired object.
	ops []jsonPatchOp

	// config is the rendered desired machine configuration the node has to accept. For an in-place
	// Talos upgrade it names the installer the node already runs, because the installer the node
	// installs is not a change the DryRun of the node decides.
	config []byte

	// reason is why the Machine or MachineSet has to roll out; "" means a node can apply the change
	// in place.
	reason string

	// versionChange is true when the Kubernetes version changes.
	versionChange bool

	// unchanged is true when the TalosConfig or TalosConfigTemplate spec is the same, so the update
	// has nothing to apply unless a provisioning-only infrastructure field changes.
	unchanged bool
}

// planInPlaceUpdate is the pipeline both CanUpdate hooks share: it decodes the machine configuration
// spec of the current and the desired bootstrap object, renders the machine configuration the way
// the bootstrap provider builds it, diffs it and runs the reboot guard.
//
// The machine configuration of a TalosConfig is not its spec: it is the base configuration with the
// configuration and strategic patches applied. A configuration the hooks cannot render, or not yet,
// and an installer change on a node that does not report the Talos image it runs are errors: Cluster
// API caches a refusal and replaces the Machines, which reprovisions their hosts, while it retries a
// failed hook.
func (h *Handler) planInPlaceUpdate(
	ctx context.Context,
	current, desired runtime.RawExtension,
	currentMachine, desiredMachine clusterv1.Machine,
) (inPlacePlan, error) {
	currentVersion, desiredVersion := currentMachine.Spec.Version, desiredMachine.Spec.Version

	currentSpec, err := talosConfigSpec(current)
	if err != nil {
		return inPlacePlan{}, err
	}

	desiredSpec, err := talosConfigSpec(desired)
	if err != nil {
		return inPlacePlan{}, err
	}

	if currentSpec.TalosVersion != desiredSpec.TalosVersion {
		return inPlacePlan{reason: "the Talos version changes"}, nil
	}

	currentConfig, currentMetadataPending, err := h.renderMachineConfig(ctx, currentSpec, currentMachine)
	if err != nil {
		return inPlacePlan{}, errors.Wrapf(err, "rendering the current machine configuration of machine %q", currentMachine.Name)
	}

	desiredConfig, desiredMetadataPending, err := h.renderMachineConfig(ctx, desiredSpec, desiredMachine)
	if err != nil {
		return inPlacePlan{}, errors.Wrapf(err, "rendering the desired machine configuration of machine %q", desiredMachine.Name)
	}

	// A rendering with pending metadata leaves out the strategic patches that still contain a
	// template expression, so it is not the machine configuration of the machine.
	if currentMetadataPending || desiredMetadataPending {
		return inPlacePlan{}, errors.Wrapf(errMetadataPending, "machine %q", desiredMachine.Name)
	}

	ops, err := configDiff(currentConfig, desiredConfig)
	if err != nil {
		return inPlacePlan{}, err
	}

	if reason := rebootRequiredReason(ops); reason != "" {
		return inPlacePlan{reason: reason}, nil
	}

	currentInstaller, err := installerImage(currentConfig)
	if err != nil {
		return inPlacePlan{}, err
	}

	desiredInstaller, err := installerImage(desiredConfig)
	if err != nil {
		return inPlacePlan{}, err
	}

	if currentInstaller != desiredInstaller {
		decision, err := h.installerUpgrade(ctx, desiredConfig, desiredMachine)
		if err != nil {
			return inPlacePlan{}, errors.Wrapf(err, "deciding the change of the Talos installer of machine %q to %q", desiredMachine.Name, desiredInstaller)
		}

		if decision.InPlace {
			// The node installs the Talos image its machine configuration names and reboots into it,
			// so the DryRun that decides the change is run without the installer: it answers for every
			// other part of the configuration.
			config, err := withInstaller(desiredConfig, currentInstaller)
			if err != nil {
				return inPlacePlan{}, err
			}

			h.log.Info("the machine installs the Talos installer of its machine configuration in place", "machine", desiredMachine.Name, "reason", decision.Reason)

			return inPlacePlan{ops: ops, config: config, versionChange: currentVersion != desiredVersion}, nil
		}

		// A configuration that names the installer the node already runs installs nothing, so the
		// DryRun decides it like any other change.
		if !decision.Running {
			return inPlacePlan{reason: decision.Reason}, nil
		}
	}

	if len(ops) == 0 && currentVersion == desiredVersion {
		// A spec that changes but renders the same machine configuration is an in-place update
		// with nothing to apply.
		if equalJSON(currentSpec, desiredSpec) {
			return inPlacePlan{unchanged: true}, nil
		}
	}

	return inPlacePlan{ops: ops, config: desiredConfig, versionChange: currentVersion != desiredVersion}, nil
}

// dryRunReason returns why a machine configuration change has to roll out, or "" when the node
// accepts it with mode ApplyConfigurationRequest_NO_REBOOT after a DryRun.
func (h *Handler) dryRunReason(ctx context.Context, applier Applier, endpoint string, config []byte) (string, error) {
	status, err := applier.DryRun(ctx, endpoint, config)
	if err != nil {
		return "", err
	}

	if status.RebootRequired {
		return fmt.Sprintf("Talos needs a reboot to apply the machine configuration at %q: %s", endpoint, status.Details), nil
	}

	return "", nil
}

// node returns the Talos API address of a machine and the applier that reaches it with the
// talosconfig the bootstrap provider created for its cluster. A hook request carries only the specs
// of the objects, so the address is read from the Machine in the management cluster.
func (h *Handler) node(ctx context.Context, machine clusterv1.Machine) (string, Applier, error) {
	address, err := h.machineAddress(ctx, machine)
	if err != nil {
		return "", nil, errors.Wrapf(err, "reading the address of machine %q", machine.Name)
	}

	if address == "" {
		return "", nil, errors.Errorf("machine %q has no address in its status, so its Talos API cannot be reached", machine.Name)
	}

	config, err := h.clusterTalosConfig(ctx, machine.Namespace, machine.Spec.ClusterName)
	if err != nil {
		return "", nil, err
	}

	return address, h.newApplier(machine.Spec.ClusterName, config), nil
}

// clusterTalosConfig reads the talosconfig the bootstrap provider keeps for a cluster.
func (h *Handler) clusterTalosConfig(ctx context.Context, namespace, clusterName string) (*talosconfig.Config, error) {
	name := clusterName + talosConfigSecretName

	data, err := h.metadata.Secret(ctx, namespace, name)
	if err != nil {
		return nil, err
	}

	if data == nil {
		return nil, errors.Errorf("the talosconfig secret %q of cluster %q does not exist yet, so no machine of the cluster can be reached", name, clusterName)
	}

	config, err := talosconfig.FromBytes(data[talosConfigSecretKey])
	if err != nil {
		return nil, errors.Wrapf(err, "decoding the talosconfig in the secret %q of cluster %q", name, clusterName)
	}

	return config, nil
}

// machineAddress returns the address of a machine that the handler's endpoint rule accepts as a
// Talos API endpoint, out of the addresses the infrastructure provider reported.
func (h *Handler) machineAddress(ctx context.Context, machine clusterv1.Machine) (string, error) {
	addresses, err := h.metadata.MachineAddresses(ctx, machine.Namespace, machine.Name)
	if err != nil {
		return "", err
	}

	return pickMachineAddress(addresses, h.talosEndpoint), nil
}

// pickMachineAddress returns the address a hook reaches the Talos API at: the internal address the
// infrastructure provider reported, since Talos serves its API on the node's own network.
func pickMachineAddress(addresses []clusterv1.MachineAddress, endpoint func(address string) (string, bool)) string {
	for _, preferred := range []clusterv1.MachineAddressType{clusterv1.MachineInternalIP, clusterv1.MachineInternalDNS} {
		for _, address := range addresses {
			if e, ok := endpoint(address.Address); address.Type == preferred && ok {
				return e
			}
		}
	}

	for _, address := range addresses {
		if e, ok := endpoint(address.Address); ok {
			return e
		}
	}

	return ""
}

// renderMachineConfig builds the machine configuration a TalosConfig describes with the bootstrap
// provider's pkg/machineconfig: the base configuration, then the configPatches and strategicPatches,
// with their templates rendered from the metadata secret, the Cluster, the Machine and the
// templateVariables.
//
// The second return value reports that metadataFrom is set but the metadata secret does not exist
// yet: the configuration is missing the patches the metadata renders and must not be applied to a
// node.
func (h *Handler) renderMachineConfig(ctx context.Context, spec cabptv1beta1.TalosConfigSpec, machine clusterv1.Machine) ([]byte, bool, error) {
	base, standardPatches, err := h.machineConfigBase(ctx, spec, machine)
	if err != nil {
		return nil, false, err
	}

	templateData, metadataPending, err := h.templateContext(ctx, spec, machine)
	if err != nil {
		return nil, false, err
	}

	config, err := machineconfig.ApplyPatches(base, machineconfig.PatchInput{
		ConfigPatches:    spec.ConfigPatches,
		StrategicPatches: spec.StrategicPatches,
		StdPatches:       standardPatches,
		TemplateData:     templateData,
		MetadataPending:  metadataPending,
	})
	if err != nil {
		return nil, false, err
	}

	return []byte(config), metadataPending, nil
}
