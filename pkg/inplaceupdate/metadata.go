// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Read access to the management cluster objects the in-place update hooks need: the addresses
// the infrastructure provider reported for a Machine, its Cluster, the Talos secrets bundle a
// configuration is generated from, and the metadata secrets a TalosConfig's metadataFrom points at.
//
// A hook request carries only the spec of the objects, so the Machine addresses and the cluster's
// talosconfig are read here.
package inplaceupdate

import (
	"context"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/errors"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-bootstrap-provider-talos/pkg/machineconfig"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	talosmachine "github.com/siderolabs/talos/pkg/machinery/config/machine"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// MetadataReader reads the objects the hooks need to render a machine configuration and reach the
// node it is applied to. Secret returns nil data when the secret does not exist.
type MetadataReader interface {
	// Cluster returns the Cluster object of a machine.
	Cluster(ctx context.Context, namespace, name string) (*clusterv1.Cluster, error)

	// Secret returns the data of a secret, or nil when the secret does not exist.
	Secret(ctx context.Context, namespace, name string) (map[string][]byte, error)

	// MachineAddresses returns the addresses of a machine, in the order Cluster API reports them
	// in Machine status.addresses. A hook request carries only specs, so this is how a hook
	// reaches a node.
	MachineAddresses(ctx context.Context, namespace, name string) ([]clusterv1.MachineAddress, error)
}

// ControlPlaneMachineReader lists the control-plane Machines of a cluster. It is an optional
// capability of a MetadataReader: the hooks use it to wait for the whole control plane to reach the
// target Kubernetes version before syncing the bootstrap manifests.
type ControlPlaneMachineReader interface {
	// ControlPlaneMachines returns the Machines of the cluster's control plane.
	ControlPlaneMachines(ctx context.Context, namespace, clusterName string) ([]clusterv1.Machine, error)
}

// MachineReader reads the Machine as it is stored in the management cluster. It is an optional
// capability of a MetadataReader: the hooks read the annotations other controllers set on the
// Machine from it.
type MachineReader interface {
	// Machine returns the Machine of the given namespace and name.
	Machine(ctx context.Context, namespace, name string) (*clusterv1.Machine, error)
}

// MachineSetMachineReader lists the Machines Cluster API currently assigns to a machine set. It is
// an optional capability of a MetadataReader: a CanUpdateMachineSet request carries no Machine
// objects, so the hook reads the management cluster to find a live Machine it can DryRun against.
type MachineSetMachineReader interface {
	// MachineSetMachines returns the Machines of the machine set, or an empty list when the
	// machine set has no Machines yet.
	MachineSetMachines(ctx context.Context, namespace, machineSetName string) ([]clusterv1.Machine, error)
}

// ManifestSyncRecorder keeps the Kubernetes version whose bootstrap manifests were last synced to a
// cluster. It is an optional capability of a MetadataReader: the record outlives a restart of the
// provider, so a Machine update that keeps the Kubernetes version does not sync again.
type ManifestSyncRecorder interface {
	// SyncedManifestsVersion returns the recorded version, or "" when none is recorded.
	SyncedManifestsVersion(ctx context.Context, namespace, clusterName string) (string, error)

	// RecordSyncedManifests records version as synced.
	RecordSyncedManifests(ctx context.Context, namespace, clusterName, version string) error
}

// syncedManifestsAnnotation on a TalosControlPlane holds the Kubernetes version whose bootstrap
// manifests the in-place update hooks last synced to the workload cluster.
const syncedManifestsAnnotation = "controlplane.cluster.x-k8s.io/synced-bootstrap-manifests"

// NewKubeMetadataReader builds a reader that reads from the management cluster with the given client.
func NewKubeMetadataReader(c client.Client) MetadataReader {
	return &kubeMetadataReader{client: c}
}

type kubeMetadataReader struct {
	client client.Client
}

func (r *kubeMetadataReader) Cluster(ctx context.Context, namespace, name string) (*clusterv1.Cluster, error) {
	cluster := &clusterv1.Cluster{}

	if err := r.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cluster); err != nil {
		return nil, errors.Wrapf(err, "reading the Cluster %q of namespace %q", name, namespace)
	}

	return cluster, nil
}

func (r *kubeMetadataReader) MachineAddresses(ctx context.Context, namespace, name string) ([]clusterv1.MachineAddress, error) {
	machine := &clusterv1.Machine{}

	if err := r.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, machine); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		return nil, errors.Wrapf(err, "reading the Machine %q of namespace %q", name, namespace)
	}

	return machine.Status.Addresses, nil
}

func (r *kubeMetadataReader) Machine(ctx context.Context, namespace, name string) (*clusterv1.Machine, error) {
	machine := &clusterv1.Machine{}

	if err := r.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, machine); err != nil {
		return nil, errors.Wrapf(err, "reading the Machine %q of namespace %q", name, namespace)
	}

	return machine, nil
}

func (r *kubeMetadataReader) ControlPlaneMachines(ctx context.Context, namespace, clusterName string) ([]clusterv1.Machine, error) {
	machines, err := r.listMachines(ctx, namespace, map[string]string{
		clusterv1.ClusterNameLabel:         clusterName,
		clusterv1.MachineControlPlaneLabel: "",
	})
	if err != nil {
		return nil, errors.Wrapf(err, "listing the control-plane machines of cluster %q", clusterName)
	}

	return machines, nil
}

func (r *kubeMetadataReader) MachineSetMachines(ctx context.Context, namespace, machineSetName string) ([]clusterv1.Machine, error) {
	machines, err := r.listMachines(ctx, namespace, map[string]string{clusterv1.MachineSetNameLabel: machineSetName})
	if err != nil {
		return nil, errors.Wrapf(err, "listing the machines of machine set %q", machineSetName)
	}

	return machines, nil
}

// listMachines reads the Machines of namespace carrying the given labels. A machine set name is
// unique within its namespace only, so the list is restricted to that namespace.
func (r *kubeMetadataReader) listMachines(ctx context.Context, namespace string, labels map[string]string) ([]clusterv1.Machine, error) {
	list := &clusterv1.MachineList{}

	if err := r.client.List(ctx, list, client.MatchingLabels(labels), client.InNamespace(namespace)); err != nil {
		return nil, err
	}

	return list.Items, nil
}

func (r *kubeMetadataReader) SyncedManifestsVersion(ctx context.Context, namespace, clusterName string) (string, error) {
	controlPlane, err := r.controlPlane(ctx, namespace, clusterName)
	if err != nil {
		return "", err
	}

	return controlPlane.Annotations[syncedManifestsAnnotation], nil
}

func (r *kubeMetadataReader) RecordSyncedManifests(ctx context.Context, namespace, clusterName, version string) error {
	controlPlane, err := r.controlPlane(ctx, namespace, clusterName)
	if err != nil {
		return err
	}

	patch := client.MergeFrom(controlPlane.DeepCopy())

	if controlPlane.Annotations == nil {
		controlPlane.Annotations = map[string]string{}
	}

	controlPlane.Annotations[syncedManifestsAnnotation] = version

	if err := r.client.Patch(ctx, controlPlane, patch); err != nil {
		return errors.Wrapf(err, "recording the synced bootstrap manifests on TalosControlPlane %q", controlPlane.Name)
	}

	return nil
}

// controlPlane reads the TalosControlPlane the Cluster of clusterName names as its control plane.
func (r *kubeMetadataReader) controlPlane(ctx context.Context, namespace, clusterName string) (*controlplanev1beta1.TalosControlPlane, error) {
	cluster, err := r.Cluster(ctx, namespace, clusterName)
	if err != nil {
		return nil, err
	}

	ref := cluster.Spec.ControlPlaneRef
	if ref.Kind != "TalosControlPlane" || ref.APIGroup != controlplanev1beta1.GroupVersion.Group {
		return nil, errors.Errorf("the control plane of cluster %q is %s %q, not a TalosControlPlane", clusterName, ref.Kind, ref.Name)
	}

	controlPlane := &controlplanev1beta1.TalosControlPlane{}

	if err := r.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, controlPlane); err != nil {
		return nil, errors.Wrapf(err, "reading the TalosControlPlane %q of namespace %q", ref.Name, namespace)
	}

	return controlPlane, nil
}

func (r *kubeMetadataReader) Secret(ctx context.Context, namespace, name string) (map[string][]byte, error) {
	secret := &corev1.Secret{}

	if err := r.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		return nil, errors.Wrapf(err, "reading the secret %q of namespace %q", name, namespace)
	}

	return secret.Data, nil
}

// metadataSecret resolves the metadata secret a TalosConfig's metadataFrom points at.
func metadataSecret(spec cabptv1beta1.TalosConfigSpec, machine clusterv1.Machine) (string, string, error) {
	return machineconfig.MetadataSecret(&spec, machine.Spec.InfrastructureRef.Name)
}

// secretsBundleSecretName is the name the bootstrap provider stores the cluster's
// Talos secrets bundle under.
func secretsBundleSecretName(clusterName string) string {
	return clusterName + "-talos"
}

// machineConfigBase returns the base machine configuration of a TalosConfig and the standard
// patches the bootstrap provider adds to a generated one. A TalosConfig that supplies its own data
// starts from that data; a generateType TalosConfig is generated by the bootstrap provider.
func (h *Handler) machineConfigBase(ctx context.Context, spec cabptv1beta1.TalosConfigSpec, machine clusterv1.Machine) (string, []string, error) {
	switch spec.GenerateType {
	case "none", "":
		return spec.Data, nil, nil
	}

	if _, err := talosmachine.ParseType(spec.GenerateType); err != nil {
		return "", nil, errors.Errorf("the TalosConfig has no machine configuration data and generate type %q is not a Talos machine type", spec.GenerateType)
	}

	cluster, err := h.metadata.Cluster(ctx, machine.Namespace, machine.Spec.ClusterName)
	if err != nil {
		return "", nil, err
	}

	if cluster.Spec.ControlPlaneEndpoint.Host == "" {
		return "", nil, errors.Errorf("cluster %q has no control plane endpoint yet", cluster.Name)
	}

	bundle, err := h.clusterSecretsBundle(ctx, cluster, machine.Namespace)
	if err != nil {
		return "", nil, err
	}

	// The hostname is only set for machines, not machine pools, and the hook request
	// always carries a Machine.
	hostname := ""

	switch spec.Hostname.Source {
	case cabptv1beta1.HostnameSourceMachineName:
		hostname = machine.Name

	case cabptv1beta1.HostnameSourceInfrastructureName:
		hostname = machine.Spec.InfrastructureRef.Name
	}

	return machineconfig.Generate(machineconfig.GenerateInput{
		ClusterName:          cluster.Name,
		ControlPlaneEndpoint: "https://" + net.JoinHostPort(cluster.Spec.ControlPlaneEndpoint.Host, strconv.Itoa(int(cluster.Spec.ControlPlaneEndpoint.Port))),
		KubernetesVersion:    strings.TrimPrefix(machine.Spec.Version, "v"),
		TalosVersion:         spec.TalosVersion,
		SecretsBundle:        bundle,
		GenerateType:         spec.GenerateType,
		Hostname:             hostname,
		DNSDomain:            cluster.Spec.ClusterNetwork.ServiceDomain,
		PodSubnets:           cluster.Spec.ClusterNetwork.Pods.CIDRBlocks,
		ServiceSubnets:       cluster.Spec.ClusterNetwork.Services.CIDRBlocks,
	})
}

// clusterSecretsBundle reads the Talos secrets bundle the bootstrap provider generated for the
// cluster. Without a bundle the machine configuration cannot be rendered and the machine rolls out.
func (h *Handler) clusterSecretsBundle(ctx context.Context, cluster *clusterv1.Cluster, namespace string) (*secrets.Bundle, error) {
	name := secretsBundleSecretName(cluster.Name)

	data, err := h.metadata.Secret(ctx, namespace, name)
	if err != nil {
		return nil, err
	}

	if data == nil {
		return nil, errors.Errorf("the Talos secrets bundle secret %q of cluster %q does not exist yet", name, cluster.Name)
	}

	bundle := &secrets.Bundle{Clock: secrets.NewFixedClock(time.Now())}

	if _, ok := data["bundle"]; ok {
		if err := yaml.Unmarshal(data["bundle"], bundle); err != nil {
			return nil, errors.Wrapf(err, "decoding the Talos secrets bundle of cluster %q", cluster.Name)
		}

		return bundle, nil
	}

	// The legacy bundle format is still present on some clusters.
	if err := yaml.Unmarshal(data["certs"], &bundle.Certs); err != nil {
		return nil, errors.Wrapf(err, "decoding the Talos certificates of cluster %q", cluster.Name)
	}

	if err := yaml.Unmarshal(data["kubeSecrets"], &bundle.Secrets); err != nil {
		return nil, errors.Wrapf(err, "decoding the Kubernetes secrets of cluster %q", cluster.Name)
	}

	if err := yaml.Unmarshal(data["trustdInfo"], &bundle.TrustdInfo); err != nil {
		return nil, errors.Wrapf(err, "decoding the trustd information of cluster %q", cluster.Name)
	}

	bundle.Cluster = &secrets.Cluster{}

	return bundle, nil
}

// templateContext builds the data pkg/machineconfig.TemplateData renders the strategicPatches
// templates with. It returns nil when the TalosConfig uses no templates, and metadataPending while
// the metadata secret metadataFrom names, which the infrastructure provider creates after the
// bootstrap data, does not exist.
func (h *Handler) templateContext(ctx context.Context, spec cabptv1beta1.TalosConfigSpec, machine clusterv1.Machine) (map[string]any, bool, error) {
	if spec.MetadataFrom == nil && len(spec.TemplateVariables) == 0 {
		return nil, false, nil
	}

	cluster, err := h.metadata.Cluster(ctx, machine.Namespace, machine.Spec.ClusterName)
	if err != nil {
		return nil, false, err
	}

	var raw []byte

	if spec.MetadataFrom != nil {
		name, key, err := metadataSecret(spec, machine)
		if err != nil {
			return nil, false, err
		}

		data, err := h.metadata.Secret(ctx, machine.Namespace, name)
		if err != nil {
			return nil, false, err
		}

		if data == nil {
			return nil, true, nil
		}

		metadata, found := data[key]
		if !found {
			return nil, false, errors.Errorf("the metadata secret %q of machine %q has no key %q", name, machine.Name, key)
		}

		raw = metadata
	}

	data, err := machineconfig.TemplateData(raw, cluster, machine.Name, machine.Spec.InfrastructureRef.Name, spec.TemplateVariables)
	if err != nil {
		return nil, false, err
	}

	return data, false, nil
}
