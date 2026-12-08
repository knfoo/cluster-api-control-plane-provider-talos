// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Syncing the bootstrap manifests of a Talos control-plane node (kube-proxy, CoreDNS) to the
// Kubernetes cluster the node belongs to.
//
// The staged Kubernetes update patches the machine configuration of every control-plane Machine, so
// the node carries the manifests of the new Kubernetes version; the workload cluster only sees them
// once they are synced to it.
package inplaceupdate

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	"github.com/siderolabs/go-kubernetes/kubernetes"
	"github.com/siderolabs/go-kubernetes/kubernetes/manifests"
	"github.com/siderolabs/go-kubernetes/kubernetes/ssa"
	"github.com/siderolabs/go-kubernetes/kubernetes/ssa/cli"
	apimachine "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/compatibility"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	// manifestSyncWaitInterval and manifestSyncWaitTimeout bound how long one hook call waits for
	// the applied bootstrap manifests to reconcile in the workload cluster.
	manifestSyncWaitInterval = 2 * time.Second
	manifestSyncWaitTimeout  = 5 * time.Second

	// kubeProxyNamespace and kubeProxyDaemonSetName name the DaemonSet the bootstrap manifests
	// manage in every Talos bootstrapped cluster.
	kubeProxyNamespace     = "kube-system"
	kubeProxyDaemonSetName = "kube-proxy"

	// workloadClientQPS and workloadClientBurst replace client-go's 5/10 limit. The manifest sync
	// dry-runs every bootstrap object inside the 10s UpdateMachine hook deadline, and a CNI from
	// extraManifests is about 90 objects: at 5/s the limiter alone exceeds the deadline on every
	// retry.
	workloadClientQPS   = 50
	workloadClientBurst = 100
)

// errManifestsNotReconciled reports manifests that were applied but are not reconciled yet. The sync
// is idempotent, so the hook retries.
var errManifestsNotReconciled = errors.New("the synced bootstrap manifests are not reconciled yet")

// ManifestSyncer applies the bootstrap manifests read from a Talos node to the workload cluster.
type ManifestSyncer interface {
	// KubernetesVersion reports the Kubernetes version the kube-proxy DaemonSet of the workload
	// cluster runs, as an image reference. A cluster without a kube-proxy is reported as an empty
	// image.
	KubernetesVersion(ctx context.Context, kubeconfig []byte) (string, error)

	// SyncManifests applies objects read from the COSI state of a control-plane node to the cluster
	// described by kubeconfig. talosVersion decides whether the server-side-apply sync is available.
	// An error wrapping errManifestsNotReconciled means the objects were applied and are still
	// reconciling.
	SyncManifests(ctx context.Context, kubeconfig []byte, objects []*unstructured.Unstructured, talosVersion string) error
}

// NewKubeManifestSyncer creates the syncer used by the extension binary.
func NewKubeManifestSyncer(log logr.Logger) ManifestSyncer {
	return &kubeManifestSyncer{log: log}
}

type kubeManifestSyncer struct {
	log logr.Logger
}

// restConfig builds the client configuration of the workload cluster from the kubeconfig
// Cluster API stores in the secret named <cluster>-kubeconfig.
func workloadClusterConfig(kubeconfig []byte) (*rest.Config, error) {
	clientConfig, err := clientcmd.NewClientConfigFromBytes(kubeconfig)
	if err != nil {
		return nil, errors.Wrap(err, "decoding the kubeconfig of the workload cluster")
	}

	config, err := clientConfig.ClientConfig()
	if err != nil {
		return nil, errors.Wrap(err, "building the client for the workload cluster")
	}

	config.QPS = workloadClientQPS
	config.Burst = workloadClientBurst

	return config, nil
}

// KubernetesVersion reads the image of the kube-proxy DaemonSet from the workload cluster.
func (s *kubeManifestSyncer) KubernetesVersion(ctx context.Context, kubeconfig []byte) (string, error) {
	restConfig, err := workloadClusterConfig(kubeconfig)
	if err != nil {
		return "", err
	}

	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return "", errors.Wrap(err, "creating the client for the workload cluster")
	}

	defer client.Close()

	daemonSet, err := client.AppsV1().DaemonSets(kubeProxyNamespace).Get(ctx, kubeProxyDaemonSetName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}

		return "", errors.Wrapf(err, "reading the %s DaemonSet of the workload cluster", kubeProxyDaemonSetName)
	}

	containers := daemonSet.Spec.Template.Spec.Containers
	if len(containers) == 0 {
		return "", errors.Errorf("the %s DaemonSet of the workload cluster has no container", kubeProxyDaemonSetName)
	}

	return containers[0].Image, nil
}

// SyncManifests applies the bootstrap manifests, choosing the server-side-apply or the legacy sync
// by the Talos version. Both paths apply the objects idempotently.
func (s *kubeManifestSyncer) SyncManifests(ctx context.Context, kubeconfig []byte, objects []*unstructured.Unstructured, talosVersion string) error {
	if len(objects) == 0 {
		return nil
	}

	restConfig, err := workloadClusterConfig(kubeconfig)
	if err != nil {
		return err
	}

	// cli.Wait and manifests.SyncWithLog take a printf-style log function.
	logFunc := func(format string, args ...any) {
		s.log.Info("syncing the bootstrap manifests", "detail", fmt.Sprintf(format, args...))
	}

	if supportsSSAManifestSync(talosVersion) {
		manager, err := ssa.NewManager(
			ctx,
			restConfig,
			constants.KubernetesFieldManagerName,
			constants.KubernetesInventoryNamespace,
			constants.KubernetesBootstrapManifestsInventoryName,
		)
		if err != nil {
			return errors.Wrap(err, "creating the inventory manager for the bootstrap manifests")
		}

		defer manager.Close()

		// ConfigMaps and Secrets are applied in their own stage, before the DaemonSet, so the
		// checksum-linked manifests reconcile after their inputs.
		//
		// The inventory is the one Talos keeps for every manifest it applied, extra and inline
		// manifests included. A prune deletes each listed object missing from objects, and Talos
		// never re-creates an object it has already listed, so a node that reads back fewer
		// manifests than it applied would take a CNI or kube-vip out of the cluster. Removing an
		// object stays with talosctl upgrade-k8s.
		changes, err := manager.Apply(ctx, objects, ssa.ApplyOptions{
			CustomStageKinds: map[schema.GroupKind]struct{}{
				schema.ParseGroupKind("ConfigMap"): {},
				schema.ParseGroupKind("Secret"):    {},
			},
			NoPrune: true,
		})
		if err != nil {
			return errors.Wrap(err, "syncing the bootstrap manifests with server-side apply")
		}

		// A short wait keeps the hook from reporting an upgrade whose kube-proxy DaemonSet is still
		// the old one: the sync is reported as pending and Cluster API calls the hook again, where
		// the apply is a no-op. It stays shorter than DefaultRequestTimeout.
		applied := false

		for _, change := range changes {
			if change.Action != ssa.UnchangedAction && change.Action != ssa.SkippedAction {
				applied = true

				break
			}
		}

		if !applied {
			return nil
		}

		waitCtx, cancel := context.WithTimeout(ctx, manifestSyncWaitTimeout)
		defer cancel()

		if err := cli.Wait(waitCtx, changes, logFunc, manager, ssa.WaitOptions{
			Interval: manifestSyncWaitInterval,
			Timeout:  manifestSyncWaitTimeout,
			FailFast: true,
		}); err != nil {
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return fmt.Errorf("%w: %s", errManifestsNotReconciled, err)
			}

			return errors.Wrap(err, "waiting for the synced bootstrap manifests of the workload cluster")
		}

		return nil
	}

	if err := manifests.SyncWithLog(ctx, objects, restConfig, false, logFunc); err != nil {
		return errors.Wrap(err, "syncing the bootstrap manifests")
	}

	return nil
}

// supportsSSAManifestSync reports whether the Talos version supports the inventory-based manifest
// sync. An empty TalosVersion means the latest release, so the SSA path is used; an unparsable tag
// falls back to the legacy sync.
func supportsSSAManifestSync(talosVersion string) bool {
	if talosVersion == "" {
		return true
	}

	version, err := compatibility.ParseTalosVersion(&apimachine.VersionInfo{Tag: talosVersion})
	if err != nil {
		return false
	}

	return version.SupportsSSAManifestSync()
}
