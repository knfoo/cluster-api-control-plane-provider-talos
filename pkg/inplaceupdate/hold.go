// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"slices"
	"strings"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// PreUpdateHookAnnotationPrefix is the prefix of the Machine annotations that hold a control-plane
// Machine. While the Machine has an annotation named <prefix>/<name>, the TalosControlPlane neither
// updates it in place nor deletes it to roll it out, and UpdateMachine does not start an update of
// the machine; an update that already started is finished.
const PreUpdateHookAnnotationPrefix = "pre-update.hook.controlplane.cluster.x-k8s.io"

// preUpdateHooks returns the sorted names of the pre-update hook annotations of the live Machine.
// A MetadataReader that cannot read Machines holds nothing.
func (h *Handler) preUpdateHooks(ctx context.Context, machine clusterv1.Machine) ([]string, error) {
	reader, ok := h.metadata.(MachineReader)
	if !ok {
		return nil, nil
	}

	live, err := reader.Machine(ctx, machine.Namespace, machine.Name)
	if err != nil {
		return nil, err
	}

	var hooks []string

	for name := range live.Annotations {
		if strings.HasPrefix(name, PreUpdateHookAnnotationPrefix+"/") {
			hooks = append(hooks, name)
		}
	}

	slices.Sort(hooks)

	return hooks, nil
}

// kubernetesUpgradeStarted is true when some Kubernetes components of the node run the target
// version and others do not.
func kubernetesUpgradeStarted(status NodeStatus, target string) bool {
	if componentsAtTarget(status, target) {
		return false
	}

	for _, component := range upgradeComponents(status) {
		if componentAtTarget(component.image(status), target) {
			return true
		}
	}

	return false
}

// updateStarted is true when the node already took a part of the update: some of its Kubernetes
// components run the target version, or it has the machine configuration naming the installer it
// is upgrading to.
func updateStarted(ctx context.Context, applier Applier, endpoint string, config []byte, status NodeStatus, target string, staged, upgrading bool) (bool, error) {
	if staged && kubernetesUpgradeStarted(status, target) {
		return true, nil
	}

	if !upgrading {
		return false, nil
	}

	dryRun, err := applier.DryRun(ctx, endpoint, config)
	if err != nil {
		return false, err
	}

	return dryRun.NoChanges, nil
}
