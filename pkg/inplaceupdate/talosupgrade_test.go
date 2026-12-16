// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Reading the installer a machine configuration names and deciding whether changing it is a Talos
// upgrade the node can take in place.
package inplaceupdate

import (
	"testing"

	. "github.com/onsi/gomega"
)

// TestParseInstaller splits installer references into their repository, their Image Factory
// schematic and the Talos version their tag names.
func TestParseInstaller(t *testing.T) {
	g := NewWithT(t)

	const schematicID = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"

	for _, test := range []struct {
		reference string
		installer installer
	}{
		{
			reference: "factory.talos.dev/installer/" + schematicID + ":v1.14.5",
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: schematicID, Version: "v1.14.5"},
		},
		{
			reference: "factory.talos.dev/metal-installer/" + schematicID + ":v1.14.5",
			installer: installer{Repository: "factory.talos.dev/metal-installer", Schematic: schematicID, Version: "v1.14.5"},
		},
		{
			reference: "factory.talos.dev/openstack-installer/" + schematicID + ":latest",
			installer: installer{Repository: "factory.talos.dev/openstack-installer", Schematic: schematicID, Version: ""},
		},
		{
			reference: "factory.talos.dev:443/metal-installer/" + schematicID + ":v1.14.5",
			installer: installer{Repository: "factory.talos.dev:443/metal-installer", Schematic: schematicID, Version: "v1.14.5"},
		},
		{
			reference: "factory.talos.dev/installer/" + schematicID,
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: schematicID, Version: ""},
		},
		{
			reference: "ghcr.io/siderolabs/talos:v1.14.6",
			installer: installer{Repository: "ghcr.io/siderolabs/talos", Schematic: "", Version: "v1.14.6"},
		},
		{
			reference: "registry.example.com:5000/talos/installer:v1.14.5",
			installer: installer{Repository: "registry.example.com:5000/talos/installer", Schematic: "", Version: "v1.14.5"},
		},
		{
			reference: "registry.example.com:5000/talos/installer",
			installer: installer{Repository: "registry.example.com:5000/talos/installer", Schematic: "", Version: ""},
		},
		{
			reference: "registry.example.com:5000/installer/" + schematicID,
			installer: installer{Repository: "registry.example.com:5000/installer", Schematic: schematicID, Version: ""},
		},
		{
			reference: "ghcr.io/siderolabs/installer@sha256:4f5c8a1b9d0e6f2a3b1c9d8e7f6a5b4c3d2e1f0a",
			installer: installer{Repository: "ghcr.io/siderolabs/installer", Schematic: "", Version: ""},
		},
	} {
		g.Expect(parseInstaller(test.reference)).To(Equal(test.installer), test.reference)
	}
}

// TestDecideUpgrade compares the installer of a machine configuration with the image the node
// runs. Only a newer patch of the minor version of the node, or the version of the node from
// another Image Factory schematic, is a Talos upgrade the node can take in place.
func TestDecideUpgrade(t *testing.T) {
	g := NewWithT(t)

	node := TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}

	for _, test := range []struct {
		installer installer
		node      TalosImage
		upgrade   upgrade
	}{
		{
			installer: installer{},
			node:      node,
			upgrade:   upgrade{InPlace: false, Reason: "the machine configuration names no Talos installer"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "aaaaaaaa", Version: "v1.14.4"},
			node:      node,
			upgrade:   upgrade{Running: true, Reason: "the Talos installer does not change"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "aaaaaaaa", Version: "v1.14.5"},
			node:      node,
			upgrade:   upgrade{InPlace: true, Reason: "the Talos installer changes from v1.14.4 to v1.14.5"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/metal-installer", Schematic: "bbbbbbbb", Version: "v1.14.4"},
			node:      node,
			upgrade:   upgrade{InPlace: true, Reason: "the Talos installer changes from schematic aaaaaaaa to bbbbbbbb"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "aaaaaaaa", Version: "v1.14.3"},
			node:      node,
			upgrade:   upgrade{InPlace: false, Reason: "the Talos installer changes from v1.14.4 to v1.14.3"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "bbbbbbbb", Version: "v1.15.1"},
			node:      node,
			upgrade:   upgrade{InPlace: false, Reason: "the Talos minor version changes"},
		},
		{
			installer: installer{Repository: "ghcr.io/siderolabs/installer", Schematic: "", Version: ""},
			node:      node,
			upgrade:   upgrade{InPlace: false, Reason: `the installer "ghcr.io/siderolabs/installer" has no Talos version`},
		},
		{
			installer: installer{Repository: "ghcr.io/siderolabs/talos", Schematic: "", Version: "v1.14.4"},
			node:      node,
			upgrade:   upgrade{InPlace: false, Reason: `the installer "ghcr.io/siderolabs/talos" cannot be compared with the image the node runs`},
		},
		{
			installer: installer{Repository: "ghcr.io/siderolabs/talos", Schematic: "", Version: "v1.14.4"},
			node:      TalosImage{Version: "v1.14.4"},
			upgrade:   upgrade{Running: true, Reason: "the Talos installer does not change"},
		},
		{
			installer: installer{Repository: "ghcr.io/siderolabs/talos", Schematic: "", Version: "v1.14.5"},
			node:      TalosImage{Version: "v1.14.4"},
			upgrade:   upgrade{InPlace: true, Reason: "the Talos installer changes from v1.14.4 to v1.14.5"},
		},
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "bbbbbbbb", Version: "v1.14.4"},
			node:      TalosImage{Version: "v1.14.4"},
			upgrade:   upgrade{InPlace: false, Reason: `the installer "factory.talos.dev/installer" cannot be compared with the image the node runs`},
		},
	} {
		decision, err := decideUpgrade(test.node, test.installer)
		g.Expect(err).NotTo(HaveOccurred(), test.installer.Repository)
		g.Expect(decision).To(Equal(test.upgrade), test.installer.Repository)
	}
}

// TestDecideUpgradeFailsForANodeWithoutATalosVersion checks that a node that answers without a Talos
// version is an error and not a reason to give the machine a new host.
func TestDecideUpgradeFailsForANodeWithoutATalosVersion(t *testing.T) {
	g := NewWithT(t)

	_, err := decideUpgrade(TalosImage{}, installer{Repository: "factory.talos.dev/installer", Schematic: "bbbbbbbb", Version: "v1.14.4"})
	g.Expect(err).To(MatchError(ContainSubstring("does not report the Talos version it runs")))
}

// TestWithInstallerOfAGeneratedInstallBlock checks that withInstaller swaps the image of an install
// block Talos rendered with null optional settings.
func TestWithInstallerOfAGeneratedInstallBlock(t *testing.T) {
	g := NewWithT(t)

	config := []byte("version: v1alpha1\nmachine:\n  install:\n    image: factory.talos.dev/nocloud-installer/aaaaaaaa:v1.14.7\n    wipe: null\n")

	out, err := withInstaller(config, "factory.talos.dev/nocloud-installer/aaaaaaaa:v1.14.5")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(string(out)).To(ContainSubstring("v1.14.5"))
	g.Expect(string(out)).NotTo(ContainSubstring("v1.14.7"))
	g.Expect(string(out)).To(ContainSubstring("wipe: null"))
}

// TestWithInstallerKeepsTheOtherInstallSettings checks that withInstaller swaps or removes only the
// image of an install block that sets more than the image, so the DryRun still sees those settings.
func TestWithInstallerKeepsTheOtherInstallSettings(t *testing.T) {
	g := NewWithT(t)

	config := []byte(`version: v1alpha1
machine:
  install:
    image: factory.talos.dev/installer/aaaaaaaa:v1.14.5
    disk: /dev/sda
`)

	swapped, err := withInstaller(config, "factory.talos.dev/installer/aaaaaaaa:v1.14.4")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(swapped)).To(ContainSubstring("image: factory.talos.dev/installer/aaaaaaaa:v1.14.4"))
	g.Expect(string(swapped)).To(ContainSubstring("disk: /dev/sda"))

	removed, err := withInstaller(config, "")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(removed)).NotTo(ContainSubstring("image:"))
	g.Expect(string(removed)).To(ContainSubstring("disk: /dev/sda"))
}

// TestInstallerOfAnUnattendedInstallConfig checks that the installer of an UnattendedInstallConfig is
// read, swapped and removed without touching the provisioning of the document.
func TestInstallerOfAnUnattendedInstallConfig(t *testing.T) {
	g := NewWithT(t)

	config := []byte(`version: v1alpha1
machine:
  network:
    hostname: control-plane-1
---
apiVersion: v1alpha1
kind: UnattendedInstallConfig
installer:
  image: factory.talos.dev/installer/aaaaaaaa:v1.14.5
provisioning:
  diskSelector:
    match: disk.transport == "nvme"
  wipe: true
`)

	image, err := installerImage(config)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(image).To(Equal("factory.talos.dev/installer/aaaaaaaa:v1.14.5"))

	swapped, err := withInstaller(config, "factory.talos.dev/installer/aaaaaaaa:v1.14.4")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(swapped)).To(ContainSubstring("image: factory.talos.dev/installer/aaaaaaaa:v1.14.4"))
	g.Expect(string(swapped)).To(ContainSubstring("wipe: true"))
	g.Expect(string(swapped)).NotTo(ContainSubstring("install:"), "no machine install block beside the UnattendedInstallConfig")

	removed, err := withInstaller(config, "")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(removed)).NotTo(ContainSubstring("image:"))
	g.Expect(string(removed)).To(ContainSubstring("kind: UnattendedInstallConfig"))
	g.Expect(string(removed)).To(ContainSubstring("wipe: true"))
}
