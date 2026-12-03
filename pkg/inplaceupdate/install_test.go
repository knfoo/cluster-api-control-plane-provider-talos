// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"errors"
	"fmt"
	"testing"

	. "github.com/onsi/gomega"
	machineruntime "github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
)

// installerUpdateRequest asks to update control-plane-1 to the installer
// factory.talos.dev/installer/aaaaaaaa:v1.14.5.
func installerUpdateRequest() *runtimehooksv1.UpdateMachineRequest {
	return &runtimehooksv1.UpdateMachineRequest{
		Desired: runtimehooksv1.UpdateMachineRequestObjects{
			Machine:               machine("control-plane-1", "v1.33.1"),
			InfrastructureMachine: infraMachine("talos-image"),
			BootstrapConfig:       talosConfig("talosconfig-1", installerConfig("aaaaaaaa", "v1.14.5")),
		},
	}
}

// TestUpdateMachineInstallsOnceAfterTheDrain checks that the installer is installed once, only
// after the node is drained, outside the hook requests that answer in progress while it runs, and
// that the node is rebooted once after the install finished.
func TestUpdateMachineInstallsOnceAfterTheDrain(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	applier.upgradeGate = make(chan struct{})
	drainer := &fakeDrainer{}
	handler := fakeHandler(applier, clusterMetadata().withKubeconfig())
	handler.nodeDrainer = drainer
	request := installerUpdateRequest()

	for range 3 {
		resp := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
		g.Expect(resp.Message).To(ContainSubstring("draining"))
	}

	g.Expect(handler.installs).To(BeEmpty(), "nothing is installed while the node is draining")

	drainer.drained = true

	for range 3 {
		resp := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
		g.Expect(resp.Message).To(ContainSubstring("is installing the Talos installer"))
	}

	g.Expect(handler.installs).To(HaveLen(1), "one install runs for the machine across hook calls")
	g.Expect(applier.reboots).To(BeZero(), "the node is not rebooted while the install runs")

	close(applier.upgradeGate)
	finishInstalls(handler)

	g.Expect(applier.pulls).To(Equal([]string{"factory.talos.dev/installer/aaaaaaaa:v1.14.5"}))
	g.Expect(applier.upgrades).To(HaveLen(1))

	for range 2 {
		resp := &runtimehooksv1.UpdateMachineResponse{}
		handler.UpdateMachine(context.Background(), request, resp)

		g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
		g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	}

	g.Expect(applier.reboots).To(Equal(1), "the node is rebooted once after the install finished")
	g.Expect(applier.upgrades).To(HaveLen(1))
	g.Expect(handler.installs).To(BeEmpty())
}

// TestUpdateMachineInstallErrors checks how an install that ended with an error is reported: an
// install the node is still running, or one that ran out of time, keeps the update in progress, and
// any other error fails the hook call once. Either way the next call starts the install again.
func TestUpdateMachineInstallErrors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		err     error
		failure bool
	}{
		{
			name:    "install failed",
			err:     errors.New("installing factory.talos.dev/installer/aaaaaaaa:v1.14.5 failed with exit code 1"),
			failure: true,
		},
		{
			name: "install already in progress",
			err:  fmt.Errorf("installing the Talos image on node %q: %w", "10.0.0.1", grpcstatus.Error(grpccodes.FailedPrecondition, "another installation/upgrade is already in progress")),
		},
		{
			name:    "other failed precondition",
			err:     grpcstatus.Error(grpccodes.FailedPrecondition, "the node is not installed"),
			failure: true,
		},
		{
			name: "context deadline exceeded",
			err:  fmt.Errorf("pulling the Talos installer on node %q: %w", "10.0.0.1", context.DeadlineExceeded),
		},
		{
			name: "gRPC deadline exceeded",
			err:  grpcstatus.Error(grpccodes.DeadlineExceeded, "context deadline exceeded"),
		},
		{
			name:    "installer not found",
			err:     grpcstatus.Error(grpccodes.NotFound, "factory.talos.dev/installer/aaaaaaaa:v1.14.99: not found"),
			failure: true,
		},
		{
			name:    "invalid argument",
			err:     grpcstatus.Error(grpccodes.InvalidArgument, "invalid image reference"),
			failure: true,
		},
		{
			name: "node unavailable",
			err:  grpcstatus.Error(grpccodes.Unavailable, "connection error"),
		},
		{
			name: "gRPC canceled",
			err:  grpcstatus.Error(grpccodes.Canceled, "context canceled"),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			applier := newFakeApplier()
			applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
			applier.upgradeError = tt.err
			handler := fakeHandler(applier, clusterMetadata())
			request := installerUpdateRequest()

			started := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, started)

			g.Expect(started.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(started.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))

			finishInstalls(handler)

			ended := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, ended)

			if tt.failure {
				g.Expect(ended.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
				g.Expect(ended.Message).To(ContainSubstring("installing the Talos image machine \"control-plane-1\" names"))
			} else {
				g.Expect(ended.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
				g.Expect(ended.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
				g.Expect(ended.Message).To(ContainSubstring("is installing the Talos installer"))
			}

			g.Expect(applier.reboots).To(BeZero())
			g.Expect(handler.installs).To(BeEmpty(), "an install that ended is forgotten")

			applier.upgradeError = nil

			retried := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, retried)

			g.Expect(retried.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(handler.installs).To(HaveLen(1), "the next call starts the install again")

			finishInstalls(handler)

			g.Expect(applier.upgrades).To(HaveLen(2))
		})
	}
}

// TestUpdateMachineNodeStatusUnreachable checks that a node whose Talos API does not answer, as
// while it reboots, keeps an installer update in progress, and still fails any other update.
func TestUpdateMachineNodeStatusUnreachable(t *testing.T) {
	for _, tt := range []struct {
		name    string
		config  string
		err     error
		failure bool
	}{
		{
			name:   "installer update, unavailable",
			config: installerConfig("aaaaaaaa", "v1.14.5"),
			err:    fmt.Errorf("reading the node status of %q: %w", "10.0.0.1", grpcstatus.Error(grpccodes.Unavailable, "connection error")),
		},
		{
			name:   "installer update, connection refused",
			config: installerConfig("aaaaaaaa", "v1.14.5"),
			err:    errors.New("dial tcp 10.0.0.1:50000: connect: connection refused"),
		},
		{
			name:    "installer update, other error",
			config:  installerConfig("aaaaaaaa", "v1.14.5"),
			err:     grpcstatus.Error(grpccodes.PermissionDenied, "not authorized"),
			failure: true,
		},
		{
			name:    "configuration update, unavailable",
			config:  changedConfig,
			err:     grpcstatus.Error(grpccodes.Unavailable, "connection error"),
			failure: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			applier := newFakeApplier()
			applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
			applier.nodeStatusError = tt.err
			handler := fakeHandler(applier, clusterMetadata())

			request := installerUpdateRequest()
			request.Desired.BootstrapConfig = talosConfig("talosconfig-1", tt.config)

			resp := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, resp)

			if tt.failure {
				g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusFailure))
			} else {
				g.Expect(resp.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
				g.Expect(resp.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
				g.Expect(resp.Message).To(ContainSubstring("is booting the Talos installer"))
			}

			g.Expect(applier.applyRuns).To(BeZero())
			g.Expect(handler.installs).To(BeEmpty())
		})
	}
}

// controlPlaneMetadata adds the control-plane Machines of the cluster to the fake cluster objects.
type controlPlaneMetadata struct {
	*fakeMetadata

	machines []clusterv1.Machine
}

func (m *controlPlaneMetadata) ControlPlaneMachines(_ context.Context, _, _ string) ([]clusterv1.Machine, error) {
	return m.machines, nil
}

// TestUpdateMachineWaitsForHealthyEtcdPeers checks that a control-plane node is neither installed
// nor rebooted while the etcd member of a control-plane peer is not healthy.
func TestUpdateMachineWaitsForHealthyEtcdPeers(t *testing.T) {
	g := NewWithT(t)

	applier := newFakeApplier()
	applier.node = controlPlaneNode()
	applier.image = TalosImage{Version: "v1.14.4", Schematic: "aaaaaaaa"}
	applier.etcdErrors = map[string]error{"10.0.0.2": errors.New("the etcd member of Talos node \"10.0.0.2\" reports errors: etcdserver: no leader")}
	metadata := &controlPlaneMetadata{
		fakeMetadata: clusterMetadata(),
		machines:     []clusterv1.Machine{machine("control-plane-1", "v1.33.1"), machine("control-plane-2", "v1.33.1")},
	}
	handler := fakeHandler(applier, metadata)
	request := installerUpdateRequest()

	held := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, held)

	g.Expect(held.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(held.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
	g.Expect(held.Message).To(ContainSubstring("etcdserver: no leader"))
	g.Expect(handler.installs).To(BeEmpty(), "nothing is installed while a peer's etcd member is not healthy")

	delete(applier.etcdErrors, "10.0.0.2")

	started := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, started)

	g.Expect(started.Message).To(ContainSubstring("is installing the Talos installer"))

	finishInstalls(handler)

	applier.etcdErrors["10.0.0.2"] = errors.New("reading the etcd status of Talos node \"10.0.0.2\": connection refused")

	installed := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, installed)

	g.Expect(installed.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(installed.Message).To(ContainSubstring("etcd"))
	g.Expect(applier.reboots).To(BeZero(), "the node is not rebooted while a peer's etcd member is not healthy")

	delete(applier.etcdErrors, "10.0.0.2")

	rebooted := &runtimehooksv1.UpdateMachineResponse{}
	handler.UpdateMachine(context.Background(), request, rebooted)

	g.Expect(rebooted.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
	g.Expect(applier.upgrades).To(HaveLen(1))
	g.Expect(applier.reboots).To(Equal(1))
}

// TestUpdateMachineWaitsForTheNodeToFinishBooting checks that a node that already runs the installer
// its machine configuration names is not reported done, nor uncordoned, while it is still booting.
func TestUpdateMachineWaitsForTheNodeToFinishBooting(t *testing.T) {
	for _, stage := range []machineruntime.MachineStage{machineruntime.MachineStageBooting, machineruntime.MachineStageRebooting, machineruntime.MachineStageUpgrading} {
		t.Run(stage.String(), func(t *testing.T) {
			g := NewWithT(t)

			applier := newFakeApplier()
			applier.image = talosImageOfInstaller("factory.talos.dev/installer/aaaaaaaa:v1.14.5")
			applier.stage = stage
			drainer := &fakeDrainer{drained: true}
			handler := fakeHandler(applier, clusterMetadata().withKubeconfig())
			handler.nodeDrainer = drainer
			request := installerUpdateRequest()

			booting := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, booting)

			g.Expect(booting.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(booting.RetryAfterSeconds).To(Equal(int32(DefaultRetryAfterSeconds)))
			g.Expect(booting.Message).To(ContainSubstring("is booting the Talos installer"))
			g.Expect(applier.applyRuns).To(BeZero())
			g.Expect(drainer.uncordonRuns).To(BeZero())

			applier.stage = machineruntime.MachineStageRunning

			applied := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, applied)

			g.Expect(applied.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(applier.applyRuns).To(Equal(1))

			done := &runtimehooksv1.UpdateMachineResponse{}
			handler.UpdateMachine(context.Background(), request, done)

			g.Expect(done.Status).To(Equal(runtimehooksv1.ResponseStatusSuccess))
			g.Expect(done.RetryAfterSeconds).To(BeZero())
			g.Expect(drainer.uncordonRuns).To(Equal(1))
			g.Expect(applier.upgrades).To(BeEmpty())
		})
	}
}
