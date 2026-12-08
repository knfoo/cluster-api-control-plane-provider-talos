// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// The addresses the manager hooks read from the Machine status to reach a node's Talos API.
package inplaceupdate

import (
	"context"
	"net/netip"
	"testing"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-bootstrap-provider-talos/pkg/machineconfig"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// metadataClient is the fake client of these tests. Like the manager's client it has the
// Cluster API and core Kubernetes types registered, which the reader's typed reads need.
func metadataClient(objects ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = clusterv1.AddToScheme(scheme)
	_ = controlplanev1beta1.AddToScheme(scheme)

	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

// TestMachineAddressesReadsTheAddressObjectsOfAMachine checks the shape Cluster API writes:
// Machine status.addresses is a list of MachineAddress objects with a type and an address
// (sigs.k8s.io/cluster-api/api/core/v1beta2.MachineAddresses), copied from the infrastructure
// provider, not a list of strings.
func TestMachineAddressesReadsTheAddressObjectsOfAMachine(t *testing.T) {
	g := NewWithT(t)

	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: "default"},
		Status: clusterv1.MachineStatus{
			Addresses: clusterv1.MachineAddresses{
				{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
				{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
			},
		},
	}

	addresses, err := NewKubeMetadataReader(metadataClient(machine)).MachineAddresses(context.Background(), "default", "worker-1")

	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(addresses).To(Equal([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
		{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
	}))
}

// TestMachineAddressesOfAMachineWithoutAddresses checks that a Machine that does not exist
// yet, or has no addresses in its status, is answered with no addresses and no error, so the
// hook can report the missing address as a machine-specific failure.
func TestMachineAddressesOfAMachineWithoutAddresses(t *testing.T) {
	g := NewWithT(t)

	machine := &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "worker-2", Namespace: "default"}}

	reader := NewKubeMetadataReader(metadataClient(machine))

	addresses, err := reader.MachineAddresses(context.Background(), "default", "worker-2")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(addresses).To(BeEmpty())

	addresses, err = reader.MachineAddresses(context.Background(), "default", "worker-that-does-not-exist")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(addresses).To(BeEmpty())
}

// everyAddressIsAnEndpoint accepts any non-empty address, so the tests below read the address order
// on its own.
func everyAddressIsAnEndpoint(address string) (string, bool) {
	return address, address != ""
}

// linkLocalEndpointRule is the rule a manager hands the handler: a link-local address is reachable
// only on the node's own link and an IPv6 link-local address carries a zone the Talos client's gRPC
// target cannot take, so it is not a Talos API endpoint.
func linkLocalEndpointRule(address string) (string, bool) {
	if address == "" {
		return "", false
	}

	ip, err := netip.ParseAddr(address)
	if err != nil {
		return address, true
	}

	if ip.IsLinkLocalUnicast() {
		return "", false
	}

	return ip.WithZone("").String(), true
}

// TestPickMachineAddressPrefersTheInternalAddress checks which of the reported addresses a
// hook addresses the Talos API at: Talos serves its API on the node's own network, so the
// internal address comes before an external one, and any address is used when the provider
// reports no internal one.
func TestPickMachineAddressPrefersTheInternalAddress(t *testing.T) {
	g := NewWithT(t)

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
		{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
	}, everyAddressIsAnEndpoint)).To(Equal("10.0.0.5"))

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineExternalDNS, Address: "worker.example.com"},
		{Type: clusterv1.MachineInternalDNS, Address: "worker.internal"},
	}, everyAddressIsAnEndpoint)).To(Equal("worker.internal"))

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
	}, everyAddressIsAnEndpoint)).To(Equal("203.0.113.10"))

	g.Expect(pickMachineAddress(nil, everyAddressIsAnEndpoint)).To(BeEmpty())
}

// TestPickMachineAddressSkipsLinkLocalAddresses checks the endpoint rule the handler was built with
// is applied to every address the provider reported, even when it is the only internal address of
// the Machine.
func TestPickMachineAddressSkipsLinkLocalAddresses(t *testing.T) {
	g := NewWithT(t)

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineInternalIP, Address: "fe80::1%eth0"},
		{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
	}, linkLocalEndpointRule)).To(Equal("10.0.0.5"))

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineInternalIP, Address: "169.254.1.1"},
		{Type: clusterv1.MachineExternalIP, Address: "203.0.113.10"},
	}, linkLocalEndpointRule)).To(Equal("203.0.113.10"))

	g.Expect(pickMachineAddress([]clusterv1.MachineAddress{
		{Type: clusterv1.MachineInternalIP, Address: "169.254.1.1"},
	}, linkLocalEndpointRule)).To(BeEmpty())
}

// TestHandlerMachineAddressUsesTheEndpointRuleItsCallerSets checks the hook reaches a machine's
// Talos API at the address the endpoint rule it was built with accepts: the internal address the
// provider reported is skipped when that rule rejects it.
func TestHandlerMachineAddressUsesTheEndpointRuleItsCallerSets(t *testing.T) {
	g := NewWithT(t)

	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: "default"},
		Status: clusterv1.MachineStatus{
			Addresses: clusterv1.MachineAddresses{
				{Type: clusterv1.MachineInternalIP, Address: "169.254.1.1"},
				{Type: clusterv1.MachineInternalIP, Address: "10.0.0.5"},
			},
		},
	}

	handler := newHandler(NewKubeMetadataReader(metadataClient(machine)), logr.Discard(), 0, nil, linkLocalEndpointRule)

	address, err := handler.machineAddress(context.Background(), *machine)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(address).To(Equal("10.0.0.5"))
}

// TestMetadataSecretResolvesThroughTheBootstrapProvider checks the hooks resolve the metadata secret
// with the bootstrap provider's exported pkg/machineconfig.MetadataSecret: the Metal3/CAPM3 defaults
// (suffix "-metadata", key "metaData") apply, and metadataFrom naming both sources is refused.
func TestMetadataSecretResolvesThroughTheBootstrapProvider(t *testing.T) {
	g := NewWithT(t)
	machine := clusterv1.Machine{Spec: clusterv1.MachineSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{Name: "worker-abc123"}}}

	name, key, err := metadataSecret(cabptv1beta1.TalosConfigSpec{MetadataFrom: &cabptv1beta1.MetadataFrom{InfrastructureMachine: &cabptv1beta1.InfrastructureMachineMetadata{}}}, machine)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(name).To(Equal("worker-abc123" + machineconfig.MetadataSecretSuffix))
	g.Expect(key).To(Equal(machineconfig.MetadataDataKey))

	_, _, err = metadataSecret(cabptv1beta1.TalosConfigSpec{MetadataFrom: &cabptv1beta1.MetadataFrom{
		SecretRef:             &cabptv1beta1.MetadataSecretRef{Name: "metal3-data-0"},
		InfrastructureMachine: &cabptv1beta1.InfrastructureMachineMetadata{},
	}}, machine)
	g.Expect(err).To(HaveOccurred())
}

// TestMachineSetMachinesReadsTheMachinesOfAMachineSet checks the capability CanUpdateMachineSet
// uses to find a node it can DryRun the machine configuration of a rollout against: the
// MachineSet controller labels every Machine it creates with the name of the machine set
// (sigs.k8s.io/cluster-api/api/core/v1beta2.MachineSetNameLabel), and Machines of another
// machine set are not returned.
func TestMachineSetMachinesReadsTheMachinesOfAMachineSet(t *testing.T) {
	g := NewWithT(t)

	worker := func(name, machineSet string) *clusterv1.Machine {
		return &clusterv1.Machine{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels: map[string]string{
					clusterv1.ClusterNameLabel:    "test-cluster",
					clusterv1.MachineSetNameLabel: machineSet,
				},
			},
		}
	}

	reader := NewKubeMetadataReader(metadataClient(
		worker("worker-1", "workers-abc123"),
		worker("worker-2", "workers-abc123"),
		worker("worker-3", "workers-def456"),
	))

	machines, err := reader.(MachineSetMachineReader).MachineSetMachines(context.Background(), "default", "workers-abc123")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(machines).To(HaveLen(2))
	g.Expect(machines[0].Name).To(Equal("worker-1"))
	g.Expect(machines[1].Name).To(Equal("worker-2"))

	machines, err = reader.(MachineSetMachineReader).MachineSetMachines(context.Background(), "default", "workers-that-do-not-exist")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(machines).To(BeEmpty())
}

// TestMachineSetMachinesReadsOnlyTheMachinesOfItsNamespace checks that the Machines of a machine
// set are read in the namespace of that machine set: a MachineSet name is unique within its
// namespace only, so a machine set of the same name in another namespace must not add its Machines
// to the rollout of this one.
func TestMachineSetMachinesReadsOnlyTheMachinesOfItsNamespace(t *testing.T) {
	g := NewWithT(t)

	worker := func(namespace, name, machineSet string) *clusterv1.Machine {
		return &clusterv1.Machine{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				Labels: map[string]string{
					clusterv1.ClusterNameLabel:    "test-cluster",
					clusterv1.MachineSetNameLabel: machineSet,
				},
			},
		}
	}

	reader := NewKubeMetadataReader(metadataClient(
		worker("default", "worker-default-1", "workers-abc123"),
		worker("default", "worker-default-2", "workers-abc123"),
		worker("other-namespace", "worker-other-1", "workers-abc123"),
		worker("other-namespace", "worker-other-2", "workers-def456"),
	))

	names := func(machines []clusterv1.Machine) []string {
		names := make([]string, 0, len(machines))

		for _, machine := range machines {
			names = append(names, machine.Name)
		}

		return names
	}

	machines, err := reader.(MachineSetMachineReader).MachineSetMachines(context.Background(), "default", "workers-abc123")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(names(machines)).To(ConsistOf("worker-default-1", "worker-default-2"))

	machines, err = reader.(MachineSetMachineReader).MachineSetMachines(context.Background(), "other-namespace", "workers-abc123")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(names(machines)).To(ConsistOf("worker-other-1"))

	machines, err = reader.(MachineSetMachineReader).MachineSetMachines(context.Background(), "namespace-without-machines", "workers-abc123")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(machines).To(BeEmpty())
}

// The synced version lives on the TalosControlPlane the Cluster names, so a restarted provider reads
// it back.
func TestManifestSyncRecorderKeepsTheVersionOnTheTalosControlPlane(t *testing.T) {
	g := NewWithT(t)

	cluster := &clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "test-cluster"},
		Spec: clusterv1.ClusterSpec{
			ControlPlaneRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: controlplanev1beta1.GroupVersion.Group,
				Kind:     "TalosControlPlane",
				Name:     "test-cluster-cp",
			},
		},
	}
	controlPlane := &controlplanev1beta1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "test-cluster-cp"},
	}

	metadataClient := metadataClient(cluster, controlPlane)
	recorder, ok := NewKubeMetadataReader(metadataClient).(ManifestSyncRecorder)
	g.Expect(ok).To(BeTrue())

	version, err := recorder.SyncedManifestsVersion(context.Background(), "default", "test-cluster")
	g.Expect(err).To(Succeed())
	g.Expect(version).To(BeEmpty())

	g.Expect(recorder.RecordSyncedManifests(context.Background(), "default", "test-cluster", "v1.36.7")).To(Succeed())

	restarted := NewKubeMetadataReader(metadataClient).(ManifestSyncRecorder)
	version, err = restarted.SyncedManifestsVersion(context.Background(), "default", "test-cluster")
	g.Expect(err).To(Succeed())
	g.Expect(version).To(Equal("v1.36.7"))

	stored := &controlplanev1beta1.TalosControlPlane{}
	g.Expect(metadataClient.Get(context.Background(), client.ObjectKeyFromObject(controlPlane), stored)).To(Succeed())
	g.Expect(stored.Annotations).To(HaveKeyWithValue(syncedManifestsAnnotation, "v1.36.7"))
}
