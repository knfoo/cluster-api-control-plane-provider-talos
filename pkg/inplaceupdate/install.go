// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package inplaceupdate

import (
	"context"
	"strings"
	"time"

	"github.com/pkg/errors"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// installTimeout bounds the pull and the install of a Talos installer on a node.
const installTimeout = 20 * time.Minute

// installJob is the pull and the install of a Talos installer on a node, which take longer than a
// hook request.
type installJob struct {
	done chan struct{}
	err  error
}

// installKey names the install of an installer on the node of a machine.
func installKey(machine clusterv1.Machine, installer string) string {
	return machine.Namespace + "/" + machine.Name + "/" + installer
}

// install starts the install of an installer on the node of a machine unless it runs, and reports
// whether it ended. An ended install is forgotten once its result is returned.
func (h *Handler) install(applier Applier, machine clusterv1.Machine, endpoint, installer string) (bool, error) {
	key := installKey(machine, installer)

	h.installsMu.Lock()
	defer h.installsMu.Unlock()

	job, ok := h.installs[key]
	if !ok {
		job = &installJob{done: make(chan struct{})}
		h.installs[key] = job

		h.log.Info("starting the install of the Talos installer on the machine", "machine", machine.Name, "endpoint", endpoint, "installer", installer)

		go func() {
			defer close(job.done)

			ctx, cancel := context.WithTimeout(context.Background(), installTimeout)
			defer cancel()

			job.err = applier.Upgrade(ctx, endpoint, installer)
			if job.err != nil {
				h.log.Info("the install of the Talos installer on the machine failed", "machine", machine.Name, "endpoint", endpoint, "installer", installer, "error", job.err.Error())

				return
			}

			h.log.Info("the install of the Talos installer on the machine finished", "machine", machine.Name, "endpoint", endpoint, "installer", installer)
		}()

		return false, nil
	}

	select {
	case <-job.done:
		delete(h.installs, key)

		return true, job.err
	default:
		return false, nil
	}
}

// installInProgress reports whether an install error leaves the update in progress: the node is
// already installing, cannot be reached, or the install ran out of time.
func installInProgress(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}

	switch grpcstatus.Code(err) {
	case grpccodes.DeadlineExceeded, grpccodes.Canceled, grpccodes.Unavailable:
		return true
	case grpccodes.FailedPrecondition:
		return strings.Contains(strings.ToLower(err.Error()), "in progress")
	default:
		return false
	}
}

// nodeUnreachable reports whether a Talos API call failed because the node cannot be reached.
func nodeUnreachable(err error) bool {
	return grpcstatus.Code(err) == grpccodes.Unavailable || strings.Contains(strings.ToLower(err.Error()), "connection refused")
}
