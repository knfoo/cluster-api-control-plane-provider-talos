// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/feature"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/pkg/inplaceupdate"
)

// preUpdateHookRequeue is how often a control plane whose rollout is held looks at its Machines again.
const preUpdateHookRequeue = 30 * time.Second

func (r *TalosControlPlaneReconciler) upgradeControlPlane(
	ctx context.Context,
	cluster *clusterv1.Cluster,
	tcp *controlplanev1.TalosControlPlane,
	controlPlane *ControlPlane,
	machinesRequireUpgrade collections.Machines,
) (ctrl.Result, error) {
	logger := controlPlane.Logger()

	if tcp.Spec.RolloutStrategy == nil || tcp.Spec.RolloutStrategy.RollingUpdate == nil {
		return ctrl.Result{}, errors.New("rolloutStrategy is not set")
	}

	switch tcp.Spec.RolloutStrategy.Type {
	case controlplanev1.RollingUpdateStrategyType:
		// A missing replica is created before the rollout goes on. The hooks that hold the Machines that
		// are left can wait for the control plane to be whole, so waiting for them first can wait forever.
		if int32(controlPlane.Machines.Len()) < tcp.Spec.GetReplicas() {
			return r.scaleUpControlPlane(ctx, cluster, tcp, controlPlane)
		}

		// A held Machine is neither updated in place nor rolled out: the rollout goes on with the other
		// Machines and waits once only held ones are left, before it surges a Machine it could not use.
		if held := machinesRequireUpgrade.Filter(hasPreUpdateHook); held.Len() > 0 {
			machinesRequireUpgrade = machinesRequireUpgrade.Difference(held)

			if machinesRequireUpgrade.Len() == 0 {
				return waitForPreUpdateHooks(logger, tcp, controlplanev1.MachinesSpecUpToDateCondition, controlplanev1.RollingUpdateInProgressReason, held), nil
			}
		}

		// RolloutStrategy is currently defaulted and validated to be RollingUpdate
		maxNodes := tcp.Spec.GetReplicas() + int32(tcp.Spec.RolloutStrategy.RollingUpdate.MaxSurge.IntValue())
		if int32(controlPlane.Machines.Len()) < maxNodes {
			// scaleUp ensures that we don't continue scaling up while waiting for Machines to have NodeRefs
			return r.scaleUpControlPlane(ctx, cluster, tcp, controlPlane)
		}

		// Without the feature gate, which is off by default, a Machine that is not up to date is
		// rolled out.
		if !feature.Gates.Enabled(feature.InPlaceUpdates) {
			return r.scaleDownControlPlane(ctx, cluster, tcp, controlPlane, machinesRequireUpgrade)
		}

		// An in-place update is only tried while the control plane has fewer Machines up to date than
		// desired. Once every desired Machine is up to date the extra Machine is removed.
		if int32(controlPlane.UpToDateMachines().Len()) >= tcp.Spec.GetReplicas() {
			return r.scaleDownControlPlane(ctx, cluster, tcp, controlPlane, machinesRequireUpgrade)
		}

		// The Machine the rollout would delete is the one the in-place update is tried on first.
		deleteMachine, err := selectMachineForScaleDown(ctx, controlPlane, machinesRequireUpgrade)
		if err != nil {
			return ctrl.Result{}, errors.Wrap(err, "failed to pick Control Plane Machine to scale down")
		}

		// The pick prefers an unhealthy Machine of the whole control plane, which can be a held one.
		if hasPreUpdateHook(deleteMachine) {
			return waitForPreUpdateHooks(logger, tcp, controlplanev1.MachinesSpecUpToDateCondition, controlplanev1.RollingUpdateInProgressReason, collections.FromMachines(deleteMachine)), nil
		}

		// The checks that already run before deleting a control-plane Machine gate the in-place update:
		// while the control plane is unstable the update waits.
		wait, stable, failedMachine := r.controlPlaneChecks(ctx, tcp, controlPlane)
		if !stable {
			if failedMachine != nil && failedMachine.Name == deleteMachine.Name {
				// Only the picked Machine fails the checks, so it is removed rather than updated in place.
				return r.scaleDownControlPlane(ctx, cluster, tcp, controlPlane, collections.Machines{deleteMachine.Name: deleteMachine})
			}

			return wait, nil
		}

		machineUpToDateResult, err := controlPlane.inPlaceUpdateResult(deleteMachine)
		if err != nil {
			return ctrl.Result{}, errors.Wrapf(err, "failed to compute the in-place update for Machine %s/%s", deleteMachine.Namespace, deleteMachine.Name)
		}

		fallbackToScaleDown, err := r.tryInPlaceUpdate(ctx, controlPlane, deleteMachine, machineUpToDateResult)
		if err != nil {
			return ctrl.Result{}, errors.Wrapf(err, "failed to try an in-place update for Machine %s/%s", deleteMachine.Namespace, deleteMachine.Name)
		}
		if !fallbackToScaleDown {
			// The UpdateInProgressAnnotation and the pending UpdateMachine hook are written: the
			// Machine is kept and the Machine controller performs the update, so no Machine is
			// deleted here.
			logger.Info("machine is being updated in place", "machine", deleteMachine.Name)
			return ctrl.Result{}, nil
		}

		return r.scaleDownControlPlane(ctx, cluster, tcp, controlPlane, collections.Machines{deleteMachine.Name: deleteMachine})
	case controlplanev1.OnDeleteStrategyType:
		// nothing to do, scale up handler will take care of creating machines with the new spec
		return ctrl.Result{}, nil
	default:
		logger.Info("RolloutStrategy type is not set to RollingUpdateStrategyType, unable to determine the strategy for rolling out machines")
		return ctrl.Result{}, nil
	}
}

// hasPreUpdateHook is true when the Machine carries a pre-update hook annotation. Such a Machine is held:
// the control plane neither updates it in place nor deletes it to roll it out or to scale down.
func hasPreUpdateHook(machine *clusterv1.Machine) bool {
	for name := range machine.Annotations {
		if strings.HasPrefix(name, inplaceupdate.PreUpdateHookAnnotationPrefix+"/") {
			return true
		}
	}

	return false
}

// waitForPreUpdateHooks reports on the TalosControlPlane that the held Machines wait for their pre-update
// hooks and requeues. Removing an annotation also changes the Machine, which reconciles the control plane.
func waitForPreUpdateHooks(logger logr.Logger, tcp *controlplanev1.TalosControlPlane, conditionType, reason string, held collections.Machines) ctrl.Result {
	names := held.Names()
	slices.Sort(names)

	logger.Info("waiting for the pre-update hooks of machines", "machines", names)

	conditions.Set(tcp, metav1.Condition{
		Type:    conditionType,
		Status:  metav1.ConditionFalse,
		Reason:  reason,
		Message: fmt.Sprintf("Waiting for the pre-update hooks of machines %s", strings.Join(names, ", ")),
	})

	return ctrl.Result{RequeueAfter: preUpdateHookRequeue}
}
