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
			upgrade:   upgrade{InPlace: false, Reason: "the Talos installer does not change"},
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
			upgrade:   upgrade{InPlace: false, Reason: "the Talos installer does not change"},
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
		{
			installer: installer{Repository: "factory.talos.dev/installer", Schematic: "bbbbbbbb", Version: "v1.14.4"},
			node:      TalosImage{},
			upgrade:   upgrade{InPlace: false, Reason: "the machine does not report the Talos version it runs"},
		},
	} {
		g.Expect(decideUpgrade(test.node, test.installer)).To(Equal(test.upgrade), test.installer.Repository)
	}
}

// TestInstallerOnly tells an installer change from any other change Talos cannot apply without a
// reboot.
func TestInstallerOnly(t *testing.T) {
	g := NewWithT(t)

	g.Expect(installerOnly([]jsonPatchOp{{Op: "replace", Path: "/machine/install/image", Value: "factory.talos.dev/installer/aaaaaaaa:v1.14.5"}})).To(BeTrue())

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "replace", Path: "/machine/install/image", Value: "factory.talos.dev/installer/aaaaaaaa:v1.14.5"},
		{Op: "replace", Path: "/machine/install/disk", Value: "/dev/sda"},
	})).To(BeFalse(), "a change of the install disk is not an installer change")

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "replace", Path: "/machine/install", Value: map[string]any{}},
	})).To(BeFalse(), "the whole machine install changes, not only its image")

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "replace", Path: "/machine/install/image", Value: "factory.talos.dev/installer/aaaaaaaa:v1.14.5"},
		{Op: "replace", Path: "/cluster/token", Value: "new-token"},
	})).To(BeFalse(), "the cluster token changes as well")

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "add", Path: "/machine/install", Value: map[string]any{
			"image": "factory.talos.dev/nocloud-installer/aaaaaaaa:v1.14.7",
			"wipe":  nil,
		}},
	})).To(BeTrue(), "Talos writes the optional settings of the install block that are empty as null")

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "add", Path: "/machine/install", Value: map[string]any{
			"image": "factory.talos.dev/nocloud-installer/aaaaaaaa:v1.14.7",
			"wipe":  true,
		}},
	})).To(BeFalse(), "the install block wipes the machine as well")

	g.Expect(installerOnly([]jsonPatchOp{
		{Op: "add", Path: "/machine/install", Value: map[string]any{"wipe": nil}},
	})).To(BeFalse(), "the install block names no installer")

	g.Expect(installerOnly([]jsonPatchOp{{Op: "replace", Path: "/machine/network/hostname", Value: "control-plane-2"}})).To(BeFalse())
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
