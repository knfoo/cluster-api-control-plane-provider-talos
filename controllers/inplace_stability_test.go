// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	"github.com/siderolabs/crypto/tls"
	"github.com/siderolabs/crypto/x509"
	"github.com/siderolabs/talos/pkg/machinery/api/common"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/proto"
	"github.com/siderolabs/talos/pkg/machinery/role"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/anypb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	utilfeature "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/feature"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
)

// caGenerator signs the identity the fake Talos API endpoints present with the OS CA of the secrets bundle.
type caGenerator struct {
	caKey []byte
	caCrt []byte
}

func (g *caGenerator) Identity(csr *x509.CertificateSigningRequest) (ca, crt []byte, err error) {
	cert, err := x509.NewCertificateFromCSRBytes(g.caCrt, g.caKey, csr.X509CertificateRequestPEM)
	if err != nil {
		return nil, nil, err
	}

	return g.caCrt, cert.X509CertificatePEM, nil
}

// fakeTalosIdentity is the certificate material every fake Talos endpoint and every Machine client shares.
type fakeTalosIdentity struct {
	bundle *secrets.Bundle
	ca     []byte
	crt    []byte
	key    []byte
}

func newFakeTalosIdentity() (*fakeTalosIdentity, error) {
	bundle, err := secrets.NewBundle(secrets.NewFixedClock(time.Now()), config.TalosVersionCurrent)
	if err != nil {
		return nil, err
	}

	clientCert, err := bundle.GenerateTalosAPIClientCertificate(role.All)
	if err != nil {
		return nil, err
	}

	return &fakeTalosIdentity{
		bundle: bundle,
		ca:     bundle.Certs.OS.Crt,
		crt:    clientCert.Crt,
		key:    clientCert.Key,
	}, nil
}

// fakeTalosNode is a Talos API endpoint that answers the event watch ensureNodesBooted runs, so the boot
// state of every Machine of a test is under the test's control.
type fakeTalosNode struct {
	addr   string
	events []*machineapi.Event
	err    error
	lock   sync.Mutex
}

func newFakeTalosNode(ctx context.Context, identity *fakeTalosIdentity) (*fakeTalosNode, error) {
	netIPs := []net.IP{
		netip.MustParseAddr("127.0.0.1").AsSlice(),
		netip.MustParseAddr("::1").AsSlice(),
	}

	serverProvider, err := tls.NewRenewingCertificateProvider(
		&caGenerator{caKey: identity.bundle.Certs.OS.Key, caCrt: identity.bundle.Certs.OS.Crt},
		x509.IPAddresses(netIPs),
	)
	if err != nil {
		return nil, err
	}

	caCertPEM, err := serverProvider.GetCA()
	if err != nil {
		return nil, err
	}

	tlsConfig, err := tls.New(
		tls.WithClientAuthType(tls.Mutual),
		tls.WithCACertPEM(caCertPEM),
		tls.WithServerCertificateProvider(serverProvider),
	)
	if err != nil {
		return nil, err
	}

	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return nil, err
	}

	node := &fakeTalosNode{addr: listener.Addr().String()}

	// EventsWatchV2 consumes the first event of the stream before forwarding the rest, so every endpoint
	// starts with an event that is not part of a boot sequence.
	node.addEvents("prime", &machineapi.SequenceEvent{Sequence: "noop", Action: machineapi.SequenceEvent_START})

	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	machineapi.RegisterMachineServiceServer(server, &fakeMachineService{node: node})

	go func() {
		_ = server.Serve(listener) //nolint:errcheck
	}()

	go func() {
		<-ctx.Done()
		server.Stop()
	}()

	return node, nil
}

// finishedBoot reports the boot sequence of the Machine behind node as done, booting reports it as running.
func (n *fakeTalosNode) finishedBoot(nodeName string) {
	n.addEvents(nodeName,
		&machineapi.SequenceEvent{Sequence: "boot", Action: machineapi.SequenceEvent_START},
		&machineapi.SequenceEvent{Sequence: "boot", Action: machineapi.SequenceEvent_STOP},
	)
}

func (n *fakeTalosNode) booting(nodeName string) {
	n.addEvents(nodeName, &machineapi.SequenceEvent{Sequence: "boot", Action: machineapi.SequenceEvent_START})
}

// failing makes the Talos API of the node answer the boot event watch with an error, the way a node whose API
// is temporarily unreachable does.
func (n *fakeTalosNode) failing(err error) {
	n.lock.Lock()
	defer n.lock.Unlock()

	n.err = err
}

func (n *fakeTalosNode) addEvents(nodeName string, events ...*machineapi.SequenceEvent) {
	n.lock.Lock()
	defer n.lock.Unlock()

	for _, event := range events {
		data, err := proto.Marshal(event)
		if err != nil {
			continue
		}

		n.events = append(n.events, &machineapi.Event{
			Metadata: &common.Metadata{Hostname: nodeName},
			Data: &anypb.Any{
				TypeUrl: "talos/runtime/" + string(event.ProtoReflect().Descriptor().FullName()),
				Value:   data,
			},
		})
	}
}

type fakeMachineService struct {
	machineapi.UnimplementedMachineServiceServer

	node *fakeTalosNode
}

func (s *fakeMachineService) Events(_ *machineapi.EventsRequest, serv machineapi.MachineService_EventsServer) error {
	s.node.lock.Lock()
	events := make([]*machineapi.Event, len(s.node.events))
	copy(events, s.node.events)
	err := s.node.err
	s.node.lock.Unlock()

	if err != nil {
		return err
	}

	for _, event := range events {
		if err := serv.Send(event); err != nil {
			return err
		}
	}

	<-serv.Context().Done()

	return serv.Context().Err()
}

// talosconfig is the secret content the reconciler turns into a client for the fake endpoints.
func (n *fakeTalosNode) talosconfig(identity *fakeTalosIdentity) string {
	return fmt.Sprintf("context: talos\ncontexts:\n  talos:\n    endpoints:\n      - https://%s\n    ca: %s\n    crt: %s\n    key: %s\n",
		n.addr,
		base64.StdEncoding.EncodeToString(identity.ca),
		base64.StdEncoding.EncodeToString(identity.crt),
		base64.StdEncoding.EncodeToString(identity.key),
	)
}

// stabilityTestControlPlane returns the three Machine control plane of a rolling update, one fake Talos
// endpoint per Machine. cp-1 is the oldest Machine in the most crowded failure domain, so it is the Machine
// an in-place update is tried on.
func stabilityTestControlPlane(ctx context.Context, tcp *controlplanev1.TalosControlPlane, identity *fakeTalosIdentity) (*clusterv1.Cluster, *ControlPlane, map[string]*fakeTalosNode, error) {
	specs := []struct {
		name          string
		failureDomain string
		created       time.Duration
	}{
		{name: "cp-1", failureDomain: "a", created: 0},
		{name: "cp-2", failureDomain: "a", created: time.Minute},
		{name: "cp-3", failureDomain: "b", created: 2 * time.Minute},
	}

	nodes := map[string]*fakeTalosNode{}
	machines := []*clusterv1.Machine{}

	for _, spec := range specs {
		node, err := newFakeTalosNode(ctx, identity)
		if err != nil {
			return nil, nil, nil, err
		}

		nodes[spec.name] = node

		machine := newControlPlaneMachine(spec.name, inFailureDomain(spec.failureDomain), outdated(), createdAt(spec.created))
		machine.Namespace = metav1.NamespaceDefault
		machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: "node-" + spec.name}
		machine.Status.Addresses = clusterv1.MachineAddresses{
			{Type: clusterv1.MachineInternalIP, Address: node.addr},
		}

		machines = append(machines, machine)
	}

	cluster := &clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: metav1.NamespaceDefault},
		Status:     clusterv1.ClusterStatus{FailureDomains: controlPlaneDomains("a", "b")},
	}

	// The in-place update only runs when the InfraMachine and the TalosConfig of every Machine can be
	// computed, so the control plane carries the objects the update would write.
	infraTemplate := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": inPlaceInfraGroupVersion,
			"kind":       inPlaceInfraTemplateKind,
			"metadata": map[string]interface{}{
				"name":      "infra-machine-template",
				"namespace": metav1.NamespaceDefault,
			},
			"spec": map[string]interface{}{"foo": "hello world"},
		},
	}

	infraObjects := map[string]*unstructured.Unstructured{}
	talosConfigs := map[string]*cabptv1.TalosConfig{}

	for _, machine := range machines {
		infraObjects[machine.Name] = &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": inPlaceInfraGroupVersion,
				"kind":       inPlaceInfraMachineKind,
				"metadata": map[string]interface{}{
					"name":      machine.Name,
					"namespace": metav1.NamespaceDefault,
					"annotations": map[string]interface{}{
						clusterv1.TemplateClonedFromNameAnnotation:      "infra-machine-template",
						clusterv1.TemplateClonedFromGroupKindAnnotation: inPlaceInfraTemplateKind + ".infrastructure.cluster.x-k8s.io",
					},
				},
				"spec": map[string]interface{}{"foo": "hello world"},
			},
		}

		talosConfigs[machine.Name] = &cabptv1.TalosConfig{
			TypeMeta: metav1.TypeMeta{Kind: "TalosConfig", APIVersion: cabptv1.GroupVersion.String()},
			ObjectMeta: metav1.ObjectMeta{
				Name:      machine.Name,
				Namespace: metav1.NamespaceDefault,
			},
			Spec: cabptv1.TalosConfigSpec{
				Data: "talosconfig of the control plane",
			},
		}
	}

	return cluster, &ControlPlane{
		TCP:           tcp,
		Cluster:       cluster,
		Machines:      collections.FromMachines(machines...),
		infraObjects:  infraObjects,
		talosConfigs:  talosConfigs,
		infraTemplate: infraTemplate,
	}, nodes, nil
}

// TestUpgradeControlPlaneChecksControlPlaneStability mirrors KubeadmControlPlane's preflight checks before an
// in-place update: the checks scaleDownControlPlane runs before deleting a control plane Machine also run
// before tryInPlaceUpdate, the control plane waits while one of its Machines is being deleted or a Talos call
// failed without naming a Machine, and the picked Machine is scaled down only when it is the one failing them.
func TestUpgradeControlPlaneChecksControlPlaneStability(t *testing.T) {
	tests := []struct {
		name                    string
		etcdHealthy             bool
		remediation             bool
		machineLeavingEtcd      string
		machineBooting          string
		machineDeleting         string
		talosCallFailing        string
		wantRequeueAfter        time.Duration
		wantInPlaceUpdate       bool
		wantScaledDown          string
		wantCondition           string
		checksPassWithoutPicked bool
	}{
		{
			name:             "wait while etcd is unhealthy",
			etcdHealthy:      false,
			wantRequeueAfter: 10 * time.Second,
		},
		{
			name:             "wait while another Machine is still booting",
			etcdHealthy:      true,
			machineBooting:   "cp-2",
			wantRequeueAfter: 10 * time.Second,
		},
		{
			name:             "wait while a remediation is in progress",
			etcdHealthy:      true,
			remediation:      true,
			wantRequeueAfter: 10 * time.Second,
			wantCondition:    "Waiting for the remediation of an unhealthy machine to complete before scaling down",
		},
		{
			name:               "wait while another Machine is still leaving etcd",
			etcdHealthy:        true,
			machineLeavingEtcd: "cp-2",
			wantRequeueAfter:   10 * time.Second,
			wantCondition:      "Waiting for machine cp-2 to leave etcd before scaling down",
		},
		{
			name:             "wait while a control plane Machine is being deleted",
			etcdHealthy:      true,
			machineDeleting:  "cp-3",
			wantRequeueAfter: 10 * time.Second,
			wantCondition:    "Waiting for control plane machines cp-3 to be deleted before scaling down",
		},
		{
			name:                    "wait while a Talos call of the picked Machine fails without naming a Machine",
			etcdHealthy:             true,
			talosCallFailing:        "cp-1",
			wantRequeueAfter:        10 * time.Second,
			checksPassWithoutPicked: true,
		},
		{
			name:              "update the picked Machine in place when the control plane is stable",
			etcdHealthy:       true,
			wantInPlaceUpdate: true,
		},
		{
			name:             "scale down the picked Machine when only it is unstable",
			etcdHealthy:      true,
			machineBooting:   "cp-1",
			wantScaledDown:   "cp-1",
			wantRequeueAfter: 5 * time.Second,
			wantCondition:    "Scaling down control plane to 3 replicas (actual 3)",
		},
	}

	identity, err := newFakeTalosIdentity()
	if err != nil {
		t.Fatalf("failed to create the fake Talos certificates: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)

			utilfeature.SetFeatureGateDuringTest(t, feature.Gates, feature.InPlaceUpdates, true)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			tcp := &controlplanev1.TalosControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp",
					Namespace: metav1.NamespaceDefault,
					Labels:    map[string]string{"cluster.x-k8s.io/cluster-name": "test-cluster"},
				},
				Spec: controlplanev1.TalosControlPlaneSpec{
					Version:  currentVersion,
					Replicas: ptr.To[int32](3),
					RolloutStrategy: &controlplanev1.RolloutStrategy{
						Type:          controlplanev1.RollingUpdateStrategyType,
						RollingUpdate: &controlplanev1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt(0))},
					},
				},
			}

			if tt.remediation {
				tcp.Annotations = map[string]string{remediationInProgressAnnotation: time.Now().UTC().Format(time.RFC3339)}
			}

			cluster, controlPlane, nodes, err := stabilityTestControlPlane(ctx, tcp, identity)
			g.Expect(err).ToNot(HaveOccurred())

			if tt.machineLeavingEtcd != "" {
				controlPlane.Machines[tt.machineLeavingEtcd].Annotations = map[string]string{etcdLeavingAnnotation: "true"}
			}

			if tt.machineDeleting != "" {
				deleting := controlPlane.Machines[tt.machineDeleting]
				deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
				deleting.Finalizers = append(deleting.Finalizers, clusterv1.MachineFinalizer)
			}

			for name, node := range nodes {
				switch name {
				case tt.talosCallFailing:
					node.failing(fmt.Errorf("the Talos API of node %s is unreachable", name))
				case tt.machineBooting:
					node.booting(name)
				default:
					node.finishedBoot(name)
				}
			}

			etcdStatus := metav1.ConditionFalse
			etcdReason := "EtcdUnhealthy"
			etcdMessage := "etcd is unhealthy"

			if tt.etcdHealthy {
				etcdStatus = metav1.ConditionTrue
				etcdReason = "EtcdHealthy"
				etcdMessage = "etcd is healthy"
			}

			conditions.Set(tcp, metav1.Condition{
				Type:    string(controlplanev1.EtcdClusterHealthyCondition),
				Status:  etcdStatus,
				Reason:  etcdReason,
				Message: etcdMessage,
			})

			scheme := runtime.NewScheme()
			g.Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
			g.Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(controlplanev1.AddToScheme(scheme)).To(Succeed())

			objs := []client.Object{
				cluster,
				tcp,
				// The reconciler takes the endpoint of the Machine it watches from the Machine's addresses,
				// so the endpoints in the secret itself do not matter.
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "test-cluster-talosconfig", Namespace: metav1.NamespaceDefault},
					Data:       map[string][]byte{"talosconfig": []byte(nodes["cp-1"].talosconfig(identity))},
				},
			}

			for _, machine := range controlPlane.Machines {
				objs = append(objs, machine, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: machine.Status.NodeRef.Name},
				})
			}

			// The last secret wins: every Machine reads the same talosconfig, the reconciler only swaps the
			// endpoint for the Machine it is watching.
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()

			var canUpdateMachineCalled []string
			var inPlaceUpdateTriggered string

			r := &TalosControlPlaneReconciler{
				Client:       c,
				APIReader:    c,
				Log:          logr.Discard(),
				ClusterCache: clustercache.NewFakeClusterCache(c, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: cluster.Name}),
				etcd:         &fakeEtcd{client: c, members: etcdMembersFor("cp-1", "cp-2", "cp-3")},
				overrideCanUpdateMachine: func(_ context.Context, machine *clusterv1.Machine) (bool, error) {
					canUpdateMachineCalled = append(canUpdateMachineCalled, machine.Name)

					return true, nil
				},
				overrideTriggerInPlaceUpdate: func(_ context.Context, machine *clusterv1.Machine, _ UpToDateResult) error {
					inPlaceUpdateTriggered = machine.Name

					return nil
				},
			}

			result, err := r.upgradeControlPlane(ctx, cluster, tcp, controlPlane, controlPlane.Machines)
			g.Expect(err).ToNot(HaveOccurred())

			if tt.wantRequeueAfter != 0 {
				g.Expect(result.RequeueAfter).To(Equal(tt.wantRequeueAfter))
			}

			if tt.wantInPlaceUpdate {
				g.Expect(result.IsZero()).To(BeTrue())
				g.Expect(canUpdateMachineCalled).To(Equal([]string{"cp-1"}), "CanUpdateMachine is called for the picked Machine")
				g.Expect(inPlaceUpdateTriggered).To(Equal("cp-1"), "the in-place update of the picked Machine is triggered")
			} else {
				g.Expect(canUpdateMachineCalled).To(BeEmpty(), "CanUpdateMachine is not called while the control plane is unstable")
				g.Expect(inPlaceUpdateTriggered).To(Equal(""), "no in-place update is triggered while the control plane is unstable")

				for name := range controlPlane.Machines {
					if name == tt.wantScaledDown {
						continue
					}

					machine := &clusterv1.Machine{}
					g.Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: name}, machine)).To(Succeed())
					g.Expect(machine.Annotations).NotTo(HaveKey(clusterv1.UpdateInProgressAnnotation), "the unstable control plane does not start an in-place update")
				}
			}

			if tt.wantScaledDown != "" {
				machine := &clusterv1.Machine{}
				err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: tt.wantScaledDown}, machine)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the only unstable Machine is scaled down instead of updated in place")

				node := &corev1.Node{}
				err = c.Get(ctx, client.ObjectKey{Name: "node-" + tt.wantScaledDown}, node)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the node of the scaled down Machine is deleted")
			}

			condition := conditions.Get(tcp, string(controlplanev1.ResizedCondition))
			if tt.wantCondition != "" {
				g.Expect(condition).NotTo(BeNil())
				g.Expect(condition.Message).To(Equal(tt.wantCondition))
			} else {
				g.Expect(condition).To(BeNil(), "no scale down started while the control plane is unstable")
			}

			if tt.checksPassWithoutPicked {
				_, stable, failedMachine := r.controlPlaneChecks(ctx, tcp, controlPlane, controlPlane.Machines["cp-1"])
				g.Expect(stable).To(BeTrue(), "the control plane is stable without the picked Machine")
				g.Expect(failedMachine).To(BeNil(), "a Talos call that failed is not attributed to a Machine")
			}
		})
	}
}
