// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Rendering of the machine configuration a TalosConfig describes: a TalosConfig created
// with generateType is generated the way the bootstrap provider generates it, and its
// strategicPatches are rendered with the data the bootstrap provider's pkg/machineconfig
// builds from the metadata secret, the Cluster and the Machine before the configuration
// is diffed.
package inplaceupdate

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/pkg/errors"
	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	"sigs.k8s.io/cluster-api/util/secret"
)

// fakeMetadata stands in for the management cluster objects the extension reads to render
// a machine configuration: the Cluster a machine belongs to, the Talos secrets bundle the
// bootstrap provider generated for that cluster, and the metadata secrets a metadataFrom
// TalosConfig points at.
type fakeMetadata struct {
	cluster          *clusterv1.Cluster
	secrets          map[string]map[string][]byte
	machineAddresses map[string][]clusterv1.MachineAddress
}

func (f *fakeMetadata) Cluster(_ context.Context, _, name string) (*clusterv1.Cluster, error) {
	if f.cluster == nil || f.cluster.Name != name {
		return nil, errors.Errorf("cluster %q does not exist", name)
	}

	return f.cluster, nil
}

func (f *fakeMetadata) Secret(_ context.Context, _, name string) (map[string][]byte, error) {
	return f.secrets[name], nil
}

func (f *fakeMetadata) MachineAddresses(_ context.Context, _, name string) ([]clusterv1.MachineAddress, error) {
	return f.machineAddresses[name], nil
}

// clusterMetadata builds the cluster and the Talos secrets bundle a generated machine
// configuration needs. The bundle is written once, so rendering the current and the
// desired configuration of the same TalosConfig produces the same configuration.
func clusterMetadata() *fakeMetadata {
	bundle, err := secrets.NewBundle(secrets.NewFixedClock(time.Now()), config.TalosVersionCurrent)
	if err != nil {
		panic(err)
	}

	bundleYAML, err := yaml.Marshal(bundle)
	if err != nil {
		panic(err)
	}

	return &fakeMetadata{
		cluster: &clusterv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: "test-cluster"},
			Spec: clusterv1.ClusterSpec{
				ControlPlaneEndpoint: clusterv1.APIEndpoint{Host: "10.0.0.1", Port: 6443},
				ClusterNetwork: clusterv1.ClusterNetwork{
					ServiceDomain: "cluster.local",
					Pods:          clusterv1.NetworkRanges{CIDRBlocks: []string{"10.244.0.0/16"}},
					Services:      clusterv1.NetworkRanges{CIDRBlocks: []string{"10.96.0.0/12"}},
				},
			},
		},
		machineAddresses: map[string][]clusterv1.MachineAddress{
			"control-plane-1": {{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}},
			"control-plane-2": {{Type: clusterv1.MachineInternalIP, Address: "10.0.0.2"}},
			"worker-1":        {{Type: clusterv1.MachineInternalIP, Address: "10.0.0.2"}},
			"worker-2":        {{Type: clusterv1.MachineInternalIP, Address: "10.0.0.1"}},
		},
		secrets: map[string]map[string][]byte{
			"test-cluster-talos":                           {"bundle": bundleYAML},
			"test-cluster" + talosConfigSecretName:         {"talosconfig": fakeTalosConfig("test-cluster", "10.0.0.1")},
			secret.Name("test-cluster", secret.Kubeconfig): {secret.KubeconfigDataName: []byte("kubeconfig-of-test-cluster")},
		},
	}
}

// withMetadata adds a metadata secret to the fake cluster objects.
func (f *fakeMetadata) withMetadata(name string, data string) *fakeMetadata {
	f.secrets[name] = map[string][]byte{"metaData": []byte(data)}

	return f
}

// generatedConfig is a TalosConfig created with generateType.
func generatedConfig(patches []string, variables map[string]string) runtime.RawExtension {
	return talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":      "v1.14.0",
		"generateType":      "controlplane",
		"strategicPatches":  patches,
		"templateVariables": variables,
	})
}

// hostnamePatch renders the hostname of the machine from the template context.
const hostnamePatch = "machine:\n  network:\n    hostname: {{ .hostname }}\n"

// clusterNamePatch renders the hostname from the cluster name under .cluster, which the
// template data carries only when the hooks pass the Cluster.
const clusterNamePatch = "machine:\n  network:\n    hostname: {{ .cluster.name }}-{{ .hostname }}\n"

// TestCanUpdateMachineRendersGeneratedConfig checks that two TalosConfigs generated with
// generateType render to the same machine configuration, so the extension does not see a
// change where there is none.
func TestCanUpdateMachineRendersGeneratedConfig(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	config := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(config, config, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectNoInPlaceUpdate(g, resp, applier)
}

// TestCanUpdateMachineFailsWithoutClusterAccess checks that the hook fails for a generated TalosConfig when the
// manager's metadata reader cannot find the cluster: it cannot generate the machine configuration, so Cluster
// API retries instead of rolling the Machine out.
func TestCanUpdateMachineFailsWithoutClusterAccess(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, &fakeMetadata{})

	config := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(config, config, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectHookFailure(g, resp, applier)
}

// TestCanUpdateMachineRendersMetadata checks that a metadataFrom TalosConfig renders its
// strategicPatches with the metadata secret the infrastructure provider (Metal3/CAPM3)
// created, plus the machine and cluster context the bootstrap provider adds.
func TestCanUpdateMachineRendersMetadata(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	metadata := clusterMetadata().withMetadata("infra-machine-metadata", "hostname: control-plane-1\nrole: controlplane\n")
	handler := fakeHandler(applier, metadata)

	patch := "machine:\n  network:\n    hostname: {{ .hostname }}-{{ .role }}\n"

	current := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":     "v1.14.0",
		"generateType":     "controlplane",
		"metadataFrom":     map[string]any{"infrastructureMachine": map[string]any{}},
		"strategicPatches": []string{patch},
	})

	desired := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":     "v1.14.0",
		"generateType":     "controlplane",
		"metadataFrom":     map[string]any{"infrastructureMachine": map[string]any{}},
		"strategicPatches": []string{"machine:\n  network:\n    hostname: {{ .cluster.name }}-{{ .role }}\n"},
	})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
}

// TestCanUpdateMachineRendersClusterWithoutMetadata checks that a TalosConfig with only
// templateVariables still gets the Cluster in the template data, as the bootstrap provider
// does: a patch reading .cluster.name renders, so the strategic patch is applied in place.
func TestCanUpdateMachineRendersClusterWithoutMetadata(t *testing.T) {
	g := NewWithT(t)
	handler := fakeHandler(newFakeApplier(), clusterMetadata())

	current := generatedConfig([]string{clusterNamePatch}, map[string]string{"hostname": "control-plane-1"})
	desired := generatedConfig([]string{clusterNamePatch}, map[string]string{"hostname": "control-plane-2"})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
}

// TestCanUpdateMachineFailsForMetadataNotYetAvailable checks the two-phase bootstrap of
// Metal3/CAPM3: the metadata claim is created after the bootstrap data, so while the
// metadata secret is missing the machine configuration is not known. The hook fails, and
// Cluster API retries until the secret is there instead of reprovisioning the host.
func TestCanUpdateMachineFailsForMetadataNotYetAvailable(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	config := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":     "v1.14.0",
		"generateType":     "controlplane",
		"metadataFrom":     map[string]any{"infrastructureMachine": map[string]any{}},
		"strategicPatches": []string{hostnamePatch},
	})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(config, config, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectHookFailure(g, resp, applier)
}

// TestCanUpdateMachineFailsForAChangeWhileTheMetadataIsPending checks a change of the strategic patches while
// the metadata secret is missing: the rendering leaves the templated patches out, so it is not the machine
// configuration and is not DryRun.
func TestCanUpdateMachineFailsForAChangeWhileTheMetadataIsPending(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	metadataConfig := func(patches ...string) runtime.RawExtension {
		return talosConfigRaw("talosconfig-1", map[string]any{
			"talosVersion":     "v1.14.0",
			"generateType":     "controlplane",
			"metadataFrom":     map[string]any{"infrastructureMachine": map[string]any{}},
			"strategicPatches": patches,
		})
	}

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(
		metadataConfig(hostnamePatch),
		metadataConfig(hostnamePatch, "machine:\n  network:\n    hostname: control-plane-2\n"),
		"talos-image", "v1.33.1", "v1.33.1",
	), resp)

	expectHookFailure(g, resp, applier)
	g.Expect(resp.Message).To(ContainSubstring("the metadata of the machine configuration is not available yet"))
}

// TestCanUpdateMachineRendersStrategicPatchesOnData checks that strategic patches on a
// TalosConfig that supplies its own machine configuration are applied through the
// bootstrap provider's configpatcher before the configuration is diffed, so changing a
// patch is an in-place update rather than a rollout.
func TestCanUpdateMachineRendersStrategicPatchesOnData(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	desired := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":     "v1.14.0",
		"data":             baseConfig,
		"strategicPatches": []string{"machine:\n  network:\n    hostname: control-plane-2\n"},
	})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(talosConfig("talosconfig-1", baseConfig), desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
}

// TestCanUpdateMachineFailsForTemplateError checks that the hook fails for a strategic patch that cannot be
// rendered: the extension does not guess a machine configuration, and a refusal would reprovision the host.
func TestCanUpdateMachineFailsForTemplateError(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())

	current := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})
	desired := generatedConfig([]string{`machine:
  network:
    hostname: {{ .hostname `}, map[string]string{"hostname": "control-plane-2"})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectHookFailure(g, resp, applier)
}

// TestCanUpdateMachineFailsForAMissingMetadataKey checks a template that reads a key the metadata secret of the
// machine does not have yet, as when a key is added to the host after the machine was provisioned. The hook
// fails until the infrastructure provider writes the key, instead of reprovisioning the host.
func TestCanUpdateMachineFailsForAMissingMetadataKey(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata().withMetadata("infra-machine-metadata", "hostname: control-plane-1\n"))

	metadataConfig := func(patch string) runtime.RawExtension {
		return talosConfigRaw("talosconfig-1", map[string]any{
			"talosVersion":     "v1.14.0",
			"generateType":     "controlplane",
			"metadataFrom":     map[string]any{"infrastructureMachine": map[string]any{}},
			"strategicPatches": []string{patch},
		})
	}

	current := metadataConfig(hostnamePatch)
	desired := metadataConfig("machine:\n  network:\n    hostname: {{ .hostname }}-{{ .cacheDiskWWID }}\n")

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	expectHookFailure(g, resp, applier)
	g.Expect(resp.Message).To(ContainSubstring("cacheDiskWWID"))
}

// TestCanUpdateMachineGeneratedConfigWinsOverData checks that a TalosConfig with a generateType
// renders from the generated machine configuration even when it also carries a data field:
// the bootstrap provider's reconcileGenerate switch ignores spec.data for a machine type,
// so the current generated TalosConfig and the same TalosConfig with a different data field
// render to the same machine configuration. The spec change is patched with nothing to apply,
// so the Machine is updated in place instead of reprovisioned.
func TestCanUpdateMachineGeneratedConfigWinsOverData(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	metadata := clusterMetadata()
	handler := fakeHandler(applier, metadata)

	current := generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"})

	desired := talosConfigRaw("talosconfig-1", map[string]any{
		"talosVersion":      "v1.14.0",
		"generateType":      "controlplane",
		"strategicPatches":  []string{hostnamePatch},
		"templateVariables": map[string]string{"hostname": "control-plane-1"},
		"data":              changedConfig,
	})

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(), canUpdateRequest(current, desired, "talos-image", "v1.33.1", "v1.33.1"), resp)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(unmarshalPatch(resp.BootstrapConfigPatch.Patch)).To(ContainElement(jsonPatchOp{Op: "add", Path: "/spec/data", Value: changedConfig}))
	g.Expect(resp.MachinePatch.Patch).To(BeEmpty())
	g.Expect(resp.InfrastructureMachinePatch.Patch).To(BeEmpty())
}

// TestUpdateMachineIdempotentGeneratedConfig checks UpdateMachine with a generated machine
// configuration: the rendered configuration is applied once, and a second call with the
// same TalosConfig reports the update as finished.
func TestUpdateMachineIdempotentGeneratedConfig(t *testing.T) {
	g := NewWithT(t)
	applier := newFakeApplier()
	handler := fakeHandler(applier, clusterMetadata())
	// fakeHandler leaves the manifest syncer nil, so this test only exercises rendering and
	// the fake node; the manifest sync itself is covered in manifestsync_test.go.

	request := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       generatedConfig([]string{hostnamePatch}, map[string]string{"hostname": "control-plane-1"}),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(applier.applyRuns).To(Equal(1))
	g.Expect(applier.applied["10.0.0.1"]).To(ContainSubstring("control-plane-1"))

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(BeZero())
	g.Expect(applier.applyRuns).To(Equal(1))
}

// nocloudInstallerSchematic is the Image Factory schematic of the installer of a Talos v1.14
// control plane node.
const nocloudInstallerSchematic = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"

func installerPatch(version string) string {
	return "machine:\n  install:\n    image: factory.talos.dev/nocloud-installer/" + nocloudInstallerSchematic + ":" + version + "\n"
}

// TestCanUpdateMachineInPlaceForAGeneratedTalosPatch checks an in-place Talos patch of a generated
// control plane configuration: a strategic patch names the installer of a newer patch of the Talos
// minor version the node runs. Talos renders the empty optional settings of the machine install
// block as null, so the diff of the install block carries the image and a null wipe, which the hook
// has to read as an installer change rather than as a change that needs a reboot.
func TestCanUpdateMachineInPlaceForAGeneratedTalosPatch(t *testing.T) {
	g := NewWithT(t)

	patches := []string{
		hostnamePatch,
		"machine:\n  sysctls:\n    net.ipv4.tcp_keepalive_time: {{ .keepalive }}\n",
		"apiVersion: v1alpha1\nkind: KubeletConfig\nconfig:\n  maxPods: 120\n",
	}
	variables := map[string]string{"hostname": "control-plane-1", "keepalive": "900"}

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.5", Schematic: nocloudInstallerSchematic}
	handler := fakeHandler(applier, clusterMetadata())

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	handler.CanUpdateMachine(context.Background(),
		canUpdateRequest(
			generatedConfig(patches, variables),
			generatedConfig(append(patches, installerPatch("v1.14.7")), variables),
			"talos-image", "v1.33.1", "v1.33.1",
		),
		resp,
	)

	g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess), "the Talos patch is applied in place")
	g.Expect(resp.BootstrapConfigPatch.Patch).NotTo(BeEmpty())
	g.Expect(applier.dryRunRuns).To(Equal(1))
	g.Expect(applier.dryRunConfigs[0]).NotTo(ContainSubstring("v1.14.7"), "the DryRun runs without the installer the node installs")
	g.Expect(applier.dryRunConfigs[0]).To(ContainSubstring(`net.ipv4.tcp_keepalive_time: "900"`), "the DryRun covers the rest of the configuration")

	update := &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       generatedConfig(append(patches, installerPatch("v1.14.7")), variables),
		},
	}

	first := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), update, first)

	g.Expect(first.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(first.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)), "the node has to boot the Talos image it installed")

	finishInstalls(handler)

	g.Expect(applier.upgrades).To(Equal([]string{"factory.talos.dev/nocloud-installer/" + nocloudInstallerSchematic + ":v1.14.7"}))

	applier.bootNode()

	second := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), update, second)

	g.Expect(second.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(second.RetryAfterSeconds).To(BeZero(), "the node runs the Talos patch the installer names")
}
