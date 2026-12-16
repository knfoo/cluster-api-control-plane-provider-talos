// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Reading the installer a machine configuration names and deciding whether changing it is a Talos
// upgrade the node can take in place.
package inplaceupdate

import (
	"fmt"
	"strings"

	"github.com/pkg/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/yaml"
)

// unattendedInstallConfigKind is the document Talos 1.14 also names the installer in. Talos rejects
// a configuration that has it beside a machine install block.
const unattendedInstallConfigKind = "UnattendedInstallConfig"

// installerSegment names the Image Factory installer path segment; the schematic ID follows it.
const installerSegment = "installer"

// installer is the installer image a machine configuration names.
type installer struct {
	// Repository is the registry and the image name, without the tag.
	Repository string

	// Schematic is the Image Factory schematic ID the installer was built from. It is empty for
	// an installer that is not an Image Factory installer.
	Schematic string

	// Version is the Talos version the tag names. It is empty when the tag is not a Talos version,
	// as with "latest" or a digest.
	Version string
}

// upgrade is the decision about a machine configuration that changes the installer of a node.
type upgrade struct {
	// InPlace is true when the node installs the desired image and boots it on the host and the
	// disks it has.
	InPlace bool

	// Running is true when the node already runs the installer, so there is nothing to install.
	Running bool

	Reason string
}

// installerImage reads the installer a rendered machine configuration names, in its machine install
// block or in its UnattendedInstallConfig. A configuration with neither names no installer.
func installerImage(config []byte) (string, error) {
	docs, err := documents(config)
	if err != nil {
		return "", err
	}

	for _, doc := range docs {
		image, found, err := unstructured.NestedString(doc, append(installerBlock(doc), "image")...)
		if err != nil {
			return "", errors.Wrapf(err, "reading the installer image of a machine configuration document")
		}

		if found {
			return image, nil
		}
	}

	return "", nil
}

// installerBlock is the path of the block that holds the installer image of a machine configuration
// document: the installer of an UnattendedInstallConfig, the machine install block of any other.
func installerBlock(doc map[string]any) []string {
	if kind, _ := doc["kind"].(string); kind == unattendedInstallConfigKind {
		return []string{"installer"}
	}

	return []string{"machine", "install"}
}

// parseInstaller splits an installer image reference into its repository, the Image Factory
// schematic it was built from and the Talos version its tag names. Image Factory installers are
// addressed as <host>/<platform>-installer/<schematic ID>:<tag>; any other reference has no
// schematic.
func parseInstaller(reference string) installer {
	image, tag := splitImageTag(reference)

	parsed := installer{Repository: image, Version: tagVersion(tag)}

	if index := strings.LastIndex(image, installerSegment+"/"); index >= 0 {
		parsed.Repository = image[:index+len(installerSegment)]
		parsed.Schematic = image[index+len(installerSegment)+1:]
	}

	return parsed
}

// splitImageTag splits an image reference into its repository and its tag. A reference that pulls
// by digest has no tag, and a registry port is not a tag.
func splitImageTag(reference string) (string, string) {
	if index := strings.Index(reference, "@"); index >= 0 {
		return reference[:index], ""
	}

	if index := strings.LastIndex(reference, ":"); index >= 0 && !strings.Contains(reference[index+1:], "/") {
		return reference[:index], reference[index+1:]
	}

	return reference, ""
}

// tagVersion is the Talos version a tag names, or "" when it is no version at all.
func tagVersion(tag string) string {
	if _, err := version.Parse(tag); err != nil {
		return ""
	}

	return tag
}

// talosVersion returns the Talos version the installer installs, or why no node installs it in place,
// whatever the node runs.
func (i installer) talosVersion() (*version.Version, string) {
	if i.Repository == "" {
		return nil, "the machine configuration names no Talos installer"
	}

	talos, err := version.Parse(i.Version)
	if err != nil {
		return nil, fmt.Sprintf("the installer %q has no Talos version", i.Repository)
	}

	return talos, ""
}

// decideUpgrade compares the installer the machine configuration names with the Talos version and
// the Image Factory schematic the node runs: a newer patch of the node's minor version, or the
// node's version from another schematic, is an in-place upgrade. Anything else needs a new host.
// A node that reports no Talos version is an error: what it runs is not known, so nothing says it
// needs a new host.
func decideUpgrade(node TalosImage, desired installer) (upgrade, error) {
	desiredVersion, reason := desired.talosVersion()
	if reason != "" {
		return upgrade{Reason: reason}, nil
	}

	if node.Version == "" {
		return upgrade{}, errors.New("the machine does not report the Talos version it runs")
	}

	nodeVersion, err := version.Parse(node.Version)
	if err != nil {
		return upgrade{Reason: fmt.Sprintf("the Talos version %q the machine runs is not a Talos version", node.Version)}, nil
	}

	if nodeVersion.Major() != desiredVersion.Major() || nodeVersion.Minor() != desiredVersion.Minor() {
		return upgrade{Reason: "the Talos minor version changes"}, nil
	}

	if nodeVersion.Patch() < desiredVersion.Patch() {
		return upgrade{InPlace: true, Reason: fmt.Sprintf("the Talos installer changes from %s to %s", node.Version, desired.Version)}, nil
	}

	if nodeVersion.Patch() > desiredVersion.Patch() {
		return upgrade{Reason: fmt.Sprintf("the Talos installer changes from %s to %s", node.Version, desired.Version)}, nil
	}

	if node.Schematic != desired.Schematic {
		if node.Schematic == "" || desired.Schematic == "" {
			return upgrade{Reason: fmt.Sprintf("the installer %q cannot be compared with the image the node runs", desired.Repository)}, nil
		}

		return upgrade{InPlace: true, Reason: fmt.Sprintf("the Talos installer changes from schematic %s to %s", node.Schematic, desired.Schematic)}, nil
	}

	return upgrade{Running: true, Reason: "the Talos installer does not change"}, nil
}

// unsetBlock is true when an installer block sets nothing. Talos writes the optional settings
// of a block that are left empty as null, so a key with no value sets nothing.
func unsetBlock(install map[string]any) bool {
	for _, value := range install {
		if value != nil {
			return false
		}
	}

	return true
}

// nodeRunsInstaller is true when the image a node runs is the installer a machine configuration
// names: the same Talos version, and for an Image Factory installer the same schematic.
func nodeRunsInstaller(node TalosImage, reference string) bool {
	desired := parseInstaller(reference)

	return desired.Version != "" && desired.Version == node.Version && desired.Schematic == node.Schematic
}

// withInstaller is a machine configuration whose installer image is the one the node runs, so a
// DryRun judges the parts of a change Talos applies live without the installer the node is about to
// install. An empty reference removes the image, and its block once that sets nothing else.
func withInstaller(config []byte, reference string) ([]byte, error) {
	docs, err := documents(config)
	if err != nil {
		return nil, err
	}

	for _, doc := range docs {
		path := installerBlock(doc)

		block, found, err := unstructured.NestedMap(doc, path...)
		if err != nil {
			return nil, errors.Wrapf(err, "reading the installer of a machine configuration document")
		}

		if !found || block["image"] == nil {
			continue
		}

		if reference == "" {
			delete(block, "image")

			if unsetBlock(block) {
				unstructured.RemoveNestedField(doc, path...)

				continue
			}

			if err := unstructured.SetNestedMap(doc, block, path...); err != nil {
				return nil, errors.Wrapf(err, "removing the installer image of a machine configuration document")
			}

			continue
		}

		if err := unstructured.SetNestedField(doc, reference, append(path, "image")...); err != nil {
			return nil, errors.Wrapf(err, "setting the installer image of a machine configuration document")
		}
	}

	chunks := make([]string, 0, len(docs))

	for _, doc := range docs {
		data, err := yaml.Marshal(doc)
		if err != nil {
			return nil, errors.Wrap(err, "encoding a machine configuration document with the installer the node runs")
		}

		chunks = append(chunks, string(data))
	}

	return []byte(strings.Join(chunks, "---\n")), nil
}
