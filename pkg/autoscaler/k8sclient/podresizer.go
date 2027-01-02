/*
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package k8sclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/golang/glog"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/clock"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"
)

// ResizeMode controls how cpvpa applies resource changes to a target.
type ResizeMode string

const (
	// ResizeModeRecreate is the legacy behaviour: patch only the PodTemplate
	// and let the workload controller roll the pods. Always safe.
	ResizeModeRecreate ResizeMode = "Recreate"

	// ResizeModeInPlace resizes each live pod via the /resize subresource and
	// deliberately does NOT patch the PodTemplate (patching it would bump the
	// pod-template-hash and make the controller roll the pods). Newly created
	// pods start at the stale template size and converge on a later poll. Pods
	// whose resize is Deferred or Infeasible are retried on the next cycle.
	ResizeModeInPlace ResizeMode = "InPlace"

	// ResizeModeInPlaceOrRecreate behaves like InPlace, but when a pod's
	// resize is reported as Infeasible for longer than the fallback grace
	// period, the pod is deleted so the owning controller can recreate it.
	// For self-healing targets that goes through a template patch and the
	// controller's rollout; for the rest cpvpa disrupts the pod directly.
	// Node-bound targets (DaemonSets) are exempt: their pods are recreated
	// on the same node, so a pod that does not fit would only be replaced
	// by a Pending twin.
	ResizeModeInPlaceOrRecreate ResizeMode = "InPlaceOrRecreate"
)

// FallbackDisruptionMethod controls how cpvpa recreates stuck pods.
type FallbackDisruptionMethod string

const (
	FallbackDisruptionEviction FallbackDisruptionMethod = "eviction"
	FallbackDisruptionDelete   FallbackDisruptionMethod = "delete"
)

// resizeRejection is a permanent reason why a /resize patch can never
// succeed for a given pod. Rejected pods are skipped (instead of being
// PATCHed again every poll) but still feed the InPlaceOrRecreate fallback,
// which recreates them without depending on in-place support.
type resizeRejection string

const (
	rejectNodeUnsupported resizeRejection = "node-without-in-place-support" // kubelet lacks InPlacePodVerticalScaling
	rejectQoSChange       resizeRejection = "qos-class-change"              // resize would change the pod's QoS class
	rejectAboveLimit      resizeRejection = "request-above-limit"           // a request would exceed its limit
	rejectPodLevel        resizeRejection = "pod-level-resources"           // pod uses pod-level resources (out of scope)
	rejectStaticPod       resizeRejection = "static-pod"
	rejectWindows         resizeRejection = "windows-pod"
	// rejectInvalidOther: the API server refused the resize as Invalid for a
	// reason not recognized above. Its cause is logged with the warning.
	rejectInvalidOther resizeRejection = "invalid-other"
)

// podStable reports whether the rejection depends only on the pod (and its
// node), not on the values cpvpa wants to apply. Pod-stable rejections hold
// for the pod's lifetime; the rest (QoS change, request above limit) are
// re-evaluated as soon as the desired values change.
func (r resizeRejection) podStable() bool {
	switch r {
	case rejectNodeUnsupported, rejectPodLevel, rejectStaticPod, rejectWindows:
		return true
	}
	return false
}

// logWarningf is the warning sink for once-per-pod rejection warnings;
// a variable so tests can count emissions.
var logWarningf = glog.Warningf

// FieldManager is the field manager cpvpa records for every write, so its
// ownership of pod and template fields is visible in managedFields and can be
// told apart from other resizers'.
const FieldManager = "cpvpa"

// ConflictPolicy decides what cpvpa does when another manager resized a pod
// field cpvpa manages.
type ConflictPolicy string

const (
	// ConflictYield (default) leaves the pod alone while the desired values
	// stay the same, and takes the fields back once when they change. A
	// yielded pod never enters the recreation fallback.
	ConflictYield ConflictPolicy = "yield"
	// ConflictOverride always re-applies cpvpa's values (the pre-detection
	// behavior). With another active resizer, both revert each other.
	ConflictOverride ConflictPolicy = "override"
)

// admissionManager marks a conflict entry for a /resize that an admission
// webhook mutated: the result is attributed to cpvpa, so ownership can't
// reveal it.
const admissionManager = "(admission webhook)"

// ResizeFallbackConfig governs the InPlaceOrRecreate fallback path.
type ResizeFallbackConfig struct {
	// GracePeriod is how long a pod must remain not-resized in-place
	// before cpvpa will patch the template and delete it.
	GracePeriod time.Duration
	// MaxPodsPerCycle caps how many pods cpvpa will evict in a single poll
	// cycle, to avoid stampedes (especially on DaemonSets). Defaults to 1.
	MaxPodsPerCycle int
	// DisruptionMethod controls how cpvpa recreates stuck pods.
	DisruptionMethod FallbackDisruptionMethod
}

// replacementStrategy describes how InPlaceOrRecreate recreates a stuck pod.
type replacementStrategy uint8

const (
	// replacementBlocked: controller would recreate at the old size (paused
	// Deployment or partitioned StatefulSet); fallback must not disrupt or patch.
	replacementBlocked replacementStrategy = iota
	// replacementDirect: cpvpa evicts/deletes the stuck pod directly (bare
	// ReplicaSet, OnDelete DaemonSet/StatefulSet, or targeted eviction of a
	// Deployment pod whose owning ReplicaSet already matches desired).
	replacementDirect
	// replacementRollout: cpvpa defers a workload-wide template patch to the
	// end of the cycle so the controller rolls pods (Deployment, RollingUpdate
	// StatefulSet/DaemonSet).
	replacementRollout
)

// workloadSnapshot captures the observed state of the target workload for a
// single reconciliation cycle.
type workloadSnapshot struct {
	SelfHealing        bool
	RecreatesNew       bool
	NodeBound          bool
	OrderedReady       bool
	Replicas           int32
	TemplatePodSpec    *v1.PodSpec
	TemplateResources  map[string]v1.ResourceRequirements
	TemplateSyncFailed bool
	RolloutInProgress  bool
	Pods               []v1.Pod

	isDeployment bool
	rsCache      map[string]rsInfo
	// podRecreatesAtDesiredOverride is used by unit test fakes to simulate a
	// Deployment whose template and pod RS already match desired.
	podRecreatesAtDesiredOverride bool
}

// podRecreatesAtDesired reports whether directly evicting a stuck Deployment
// pod will recreate it at desired without a workload-wide template rollout:
// the Deployment template already matches desired, no rollout is currently in
// progress, and the pod's owning ReplicaSet already carries desired.
func (s *workloadSnapshot) podRecreatesAtDesired(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	if s.podRecreatesAtDesiredOverride {
		return true
	}
	if !s.isDeployment || s.RolloutInProgress || !templateMatches(s.TemplateResources, desired) {
		return false
	}
	ctrl := metav1.GetControllerOf(pod)
	if ctrl == nil {
		return false
	}
	info, ok := s.rsCache[ctrl.Name]
	if !ok || !info.owned || info.uid != ctrl.UID || len(info.resources) == 0 {
		return false
	}
	return templateMatches(info.resources, desired)
}

// strategyForPod resolves the fallback replacement strategy for pod.
func (s *workloadSnapshot) strategyForPod(pod *v1.Pod, desired map[string]v1.ResourceRequirements) replacementStrategy {
	if !s.RecreatesNew {
		return replacementBlocked
	}
	if s.SelfHealing {
		if !s.NodeBound && s.podRecreatesAtDesired(pod, desired) {
			return replacementDirect
		}
		return replacementRollout
	}
	return replacementDirect
}

type resizeTarget interface {
	Observe(ctx context.Context, desired map[string]v1.ResourceRequirements) (*workloadSnapshot, error)
	PatchTemplate(ctx context.Context, resources map[string]v1.ResourceRequirements) (changed bool, updatedSpec *v1.PodSpec, err error)
}

type pendingRollout struct {
	pod *v1.Pod
	age time.Duration
}

// disruptionKind identifies which disruptive operation is being evaluated by
// resizeCycle.canDisrupt.
type disruptionKind uint8

const (
	disruptionRestart     disruptionKind = iota // RestartContainer /resize on a scheduled pod
	disruptionDirectEvict                       // direct eviction/delete (targeted Deployment, bare RS, OnDelete DS/SS)
	disruptionRollout                           // deferred workload-wide template rollout
)

// resizeCycle holds the per-reconciliation-cycle state shared across all pods
// owned by the target workload.
type resizeCycle struct {
	resizer           *podResizer
	target            resizeTarget
	snap              *workloadSnapshot
	activePods        []v1.Pod
	effectiveReplicas int32
	desired           map[string]v1.ResourceRequirements
	desiredKey        string
	now               time.Time

	// Workload-wide fallback guards derived from activePods (and updated if a
	// fresh /resize patch hits an admission mutation in this cycle).
	someDoNotFit         bool
	hasProtectedConflict bool

	// Disruption budget and per-cycle caches.
	evicted           int              // completed evictions/deletes this cycle (vs MaxPodsPerCycle)
	disrupted         int              // disruptive operations attempted this cycle (restart /resize, eviction/delete, rollout)
	availabilityStale bool             // set when any pod write observes 404/409/UID mismatch, invalidating the LIST snapshot
	templatePatched   bool             // whether PatchTemplate already mutated the template this cycle
	pendingRollout    []pendingRollout // self-healing pods awaiting deferred workload-wide template rollout
	fleetChecked      bool             // whether RollingUpdate DaemonSet fleet fit was already assessed this cycle
	fleetReason       string           // non-empty if the fleet fit check failed or found an unfit node

	result resizeResult
}

// podResizer orchestrates in-place pod resizing and recreation fallback.
type podResizer struct {
	resizeMode     ResizeMode
	fallbackConfig ResizeFallbackConfig
	dryRun         bool
	clock          clock.PassiveClock
	clientset      kubernetes.Interface
	tracker        *resizeTracker
	onConflict     ConflictPolicy // "" means ConflictYield
}

type resizeResult struct {
	TargetPods               int // pods owned by the target that we considered
	AlreadyOK                int // pods already at the desired resources
	Applied                  int // /resize patches accepted by the API server
	InProgress               int // kubelet has accepted and is applying
	Deferred                 int // kubelet says: not now, maybe later (node pressure)
	Infeasible               int // kubelet says: never on this node
	ActuationLag             int // kubelet reported resources but they differ from desired
	Evicted                  int // pods cpvpa evicted or deleted (fallback)
	RecreateTriggered        int // pods handed to the controller's rollout via a template patch
	RecreateStuck            int // self-healing pods still not resized though the template already matches desired (rollout wedged, likely unschedulable)
	EvictionBlocked          int // pods whose eviction was blocked by PDB
	FallbackSkippedNodeBound int // pods whose fallback disruption was skipped: node-bound target + Deferred/Infeasible (recreation cannot fix them)
	FallbackSkippedOldSize   int // pods whose fallback disruption was skipped: the controller would recreate them at the old size (paused Deployment, partitioned StatefulSet)
	ExternalConflict         int // pods whose managed fields another manager (or an admission webhook) set to other values
	Rejected                 int // pods whose resize was skipped: permanently rejected (see tracker rejection reasons)
	Unsupported              int // subset of Rejected: pods on nodes whose kubelet lacks InPlacePodVerticalScaling
	ActuationUnknown         int // pods at desired spec whose kubelet reports no status resources (node without in-place support); treated as converged
	WaitingToStart           int // scheduled pods skipped until at least one container is running
	Unschedulable            int // pods the scheduler reports as Unschedulable (not counted as AlreadyOK)
	Transient                int // transient errors (404 NotFound, 409 Conflict) per pod
	Errors                   int // any other unexpected error per pod
}

// resizeRunningPods enumerates pods owned by the target controller and
// brings them to `desired` via the /resize subresource.
func (r *podResizer) resizeRunningPods(ctx context.Context, target resizeTarget, desired map[string]v1.ResourceRequirements) (resizeResult, error) {
	snap, err := target.Observe(ctx, desired)
	if err != nil {
		return resizeResult{}, err
	}

	// Exclude terminal pods (Failed/Succeeded, e.g. retained Evicted pods)
	// from replica counts and sibling availability checks: a terminal pod can
	// never become Ready and must not block resizing or evicting live pods.
	// Non-terminal terminating pods (DeletionTimestamp != nil) are kept so
	// ongoing terminations still count against availability.
	activePods := make([]v1.Pod, 0, len(snap.Pods))
	for i := range snap.Pods {
		if snap.Pods[i].Status.Phase == v1.PodFailed || snap.Pods[i].Status.Phase == v1.PodSucceeded {
			continue
		}
		activePods = append(activePods, snap.Pods[i])
	}

	effectiveReplicas := snap.Replicas
	if int32(len(activePods)) > effectiveReplicas {
		effectiveReplicas = int32(len(activePods))
	}

	c := &resizeCycle{
		resizer:           r,
		target:            target,
		snap:              snap,
		activePods:        activePods,
		effectiveReplicas: effectiveReplicas,
		desired:           desired,
		desiredKey:        resourcesKey(desired),
		now:               r.clock.Now(),
		result:            resizeResult{TargetPods: len(snap.Pods)},
	}
	if r.resizeMode == ResizeModeInPlaceOrRecreate {
		if snap.NodeBound {
			for i := range activePods {
				if st := classifyResize(&activePods[i]); (st == resizeStatusDeferred || st == resizeStatusInfeasible) && !hasActuationError(&activePods[i]) {
					c.someDoNotFit = true
					break
				}
			}
		}
		if snap.SelfHealing {
			for i := range activePods {
				if r.hasProtectedConflict(&activePods[i], desired, c.desiredKey) {
					c.hasProtectedConflict = true
					break
				}
			}
		}
	}

	live := make(map[types.UID]bool, len(activePods))
	for i := range activePods {
		live[activePods[i].UID] = true
	}
	defer r.tracker.retain(live)

	for i := range activePods {
		if err := ctx.Err(); err != nil {
			glog.Warningf("resize cycle truncated after %d/%d pods: %v", i, len(activePods), err)
			break
		}
		c.reconcilePod(ctx, &activePods[i])
	}

	// Execute any deferred workload-wide fallback rollout after inspecting
	// every pod in this cycle (so admission conflicts, incomplete scans,
	// same-cycle disruptions, and previous-cycle unresolved restarts are all
	// accounted for regardless of pod iteration order).
	if len(c.pendingRollout) > 0 {
		c.executePendingRollout(ctx)
	}

	return c.result, nil
}

// ensureTemplate patches the target's pod template at most once per cycle and
// keeps the cycle snapshot's template spec in sync with the persisted object.
func (c *resizeCycle) ensureTemplate(ctx context.Context) (bool, error) {
	if c.templatePatched {
		return true, nil // already changed earlier this cycle
	}
	changed, updatedSpec, err := c.target.PatchTemplate(ctx, c.desired)
	if err != nil {
		return false, err
	}
	if updatedSpec != nil {
		c.snap.TemplatePodSpec = updatedSpec
		c.snap.TemplateResources = containerResources(updatedSpec.Containers)
	}
	if changed {
		c.templatePatched = true
	}
	return changed, nil
}

// reconcilePod evaluates and reconciles a single active pod in the cycle.
func (c *resizeCycle) reconcilePod(ctx context.Context, pod *v1.Pod) {
	r := c.resizer
	if (pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) || pod.DeletionTimestamp != nil {
		return
	}

	// A scheduled pod whose containers have never started is picked up on
	// a later poll: its node's resize support can't be told yet, and the
	// container will start from the latest spec anyway. Unscheduled pods
	// are patched (the scheduler uses the new values), and so are pods
	// whose containers ran before but are not running now (crash loop):
	// the API server accepts that resize, and the kubelet applies it on
	// the next restart — often exactly the fix an OOM-looping pod needs.
	if pod.Spec.NodeName != "" && !hasRunningContainer(pod) && !hasStartedBefore(pod) {
		c.result.WaitingToStart++
		return
	}

	// Skip an older-revision pod that does not have any container managed
	// by cpvpa (e.g. mid-rollout after a container rename): never count it
	// as AlreadyOK or disrupt it.
	if !hasManagedContainer(pod, c.desired) {
		return
	}

	patchBody, needsPatch := buildResizePatch(pod, c.desired)
	// A pod the scheduler can't place (e.g. a replacement after a
	// fallback recreation) has nothing running to confirm, so it would
	// otherwise count as AlreadyOK. Surface it; still patch it if it
	// needs a resize, since a smaller size may let it schedule.
	if msg, unschedulable := unschedulableReason(pod); unschedulable {
		c.result.Unschedulable++
		if r.tracker.firstWarning(pod.UID, "unschedulable") {
			logWarningf("pod=%s/%s can't be scheduled: %s", pod.Namespace, pod.Name, msg)
		}
		if !needsPatch {
			return
		}
	}
	if !needsPatch {
		act := actuationState(pod, c.desired)
		status := classifyResize(pod)
		if act == actuationConfirmed {
			// All managed containers are running and actuated at desired.
			// Any pod-wide PodResizePending/PodResizeInProgress condition
			// belongs to an unmanaged container (e.g. a sidecar) and must
			// not trigger fallback.
			c.result.AlreadyOK++
			r.tracker.clear(pod.UID)
		} else if status != resizeStatusOK {
			c.accountNotResized(ctx, pod, status)
		} else {
			switch act {
			case actuationMismatch:
				c.result.ActuationLag++
				firstSeen := r.tracker.markNotResized(pod.UID, c.now)
				age := c.now.Sub(firstSeen)
				glog.V(2).Infof("pod=%s/%s actuation mismatch (not resized for %s)", pod.Namespace, pod.Name, age)
				c.maybeFallback(ctx, pod, age, resizeStatusOK)
			case actuationUnknown:
				// A running container with nil status.resources: the node's
				// kubelet has no in-place support, so it cannot confirm
				// actuation. But the spec already matches desired, and such a
				// kubelet runs containers from the spec, so there is nothing
				// to do. It must NOT be treated as stuck: the fallback would
				// recreate a correctly sized pod, and its replacement (same
				// size, same kind of node) again, every grace period.
				c.result.ActuationUnknown++
				r.tracker.clear(pod.UID)
			case actuationPending:
				// A managed container is not currently running (Waiting /
				// Terminated / status absent): do not vacuously confirm
				// convergence or clear unresolved mismatch history.
				c.result.WaitingToStart++
			}
		}
		return
	}

	// Another resizer (or a webhook) set the fields cpvpa wants to change.
	// Checked before rejections: a yielded pod must never reach the
	// recreation fallback, which would evict it over someone else's sizing.
	if r.yieldToOtherManager(pod, c.desired, c.desiredKey, &c.result) {
		return
	}

	// Only a pod that still needs a resize can have it rejected; checking
	// before buildResizePatch would mark correctly sized pods as stuck.
	// A pod whose resize is permanently rejected (determined this poll or
	// on an earlier one) is skipped; the fallback machinery still sees it
	// so InPlaceOrRecreate can converge it via recreation, which does not
	// depend on in-place support.
	if reason, rejected := r.tracker.rejection(pod.UID, c.desiredKey); rejected {
		c.noteRejection(ctx, pod, reason, "")
		return
	}
	if reason, rejected := precheckResize(pod, c.desired); rejected {
		c.noteRejection(ctx, pod, reason, "")
		return
	}

	// Pace resizes that require a container restart (resizePolicy:
	// RestartContainer) across multi-replica workloads so all replicas
	// are never restarted simultaneously (pods/resize does not check PDBs).
	// Unscheduled pods (NodeName == "") have no running container to
	// interrupt and are exempt so shrinking them can unblock scheduling.
	restartRequired := pod.Spec.NodeName != "" && needsContainerRestart(pod, c.desired)
	if restartRequired && !c.canDisrupt(pod, disruptionRestart) {
		glog.V(2).Infof("deferring restart-required /resize for pod=%s/%s until siblings are ready",
			pod.Namespace, pod.Name)
		return
	}

	if r.dryRun {
		glog.Infof("dry-run: would patch /resize for pod=%s/%s: %s",
			pod.Namespace, pod.Name, string(patchBody))
		return
	}
	// Reserve the disruption slot before sending a restart-required PATCH:
	// if the response is ambiguous (500, timeout, dropped connection after
	// commit), keep it reserved for this cycle so no sibling is disrupted.
	if restartRequired {
		c.disrupted++
	}
	updated, patchErr := r.clientset.CoreV1().Pods(pod.Namespace).Patch(
		ctx,
		pod.Name,
		types.StrategicMergePatchType,
		patchBody,
		metav1.PatchOptions{FieldManager: FieldManager},
		"resize",
	)
	if patchErr != nil {
		if apierrors.IsNotFound(patchErr) || apierrors.IsConflict(patchErr) || isUIDImmutableError(patchErr) {
			// A pod disappeared, was replaced, or changed since LIST: the
			// cycle's availability snapshot is no longer reliable for any
			// subsequent disruptive action (restart, eviction, or rollout).
			c.availabilityStale = true
			c.result.Transient++
			glog.V(2).Infof("resize patch transient error for pod=%s/%s: %v",
				pod.Namespace, pod.Name, patchErr)
			return
		}
		if apierrors.IsInvalid(patchErr) {
			// Every Invalid response is a rejection: the same PATCH would
			// fail again, and it says nothing about whether the size fits
			// the node. Unrecognized causes are re-checked when the
			// desired values change, like other desired-dependent ones.
			reason, cause := rejectionReasonFromError(patchErr)
			c.noteRejection(ctx, pod, reason, cause)
			return
		}
		c.result.Errors++
		glog.Errorf("resize patch error for pod=%s/%s: %v",
			pod.Namespace, pod.Name, patchErr)
		return
	}

	c.result.Applied++
	r.tracker.finishTakeBack(updated.UID)
	// The API server accepted the PATCH, but an admission webhook can
	// still have changed the values. Re-sending would be mutated the
	// same way every poll; wait for the desired values to change.
	if _, stillDiffers := buildResizePatch(updated, c.desired); stillDiffers {
		r.tracker.clearClock(updated.UID)
		c.result.ExternalConflict++
		c.hasProtectedConflict = true
		if r.tracker.setConflict(updated.UID, admissionManager, c.desiredKey) {
			logWarningf("pod=%s/%s: the /resize was accepted but its resources were changed on admission (desired %s, got %s); "+
				"not re-sending until the desired resources change",
				updated.Namespace, updated.Name, formatResourceRequests(c.desired), formatPodRequests(updated, c.desired))
		}
		return
	}
	// A successful patch is a fresh resize attempt, so normally the
	// fallback clock restarts. Not when the pod was already reported
	// as not fitting (Deferred/Infeasible) and no value went down:
	// the new size is no easier to fit, and resetting would let a
	// node count flapping across a step boundary postpone the
	// fallback forever.
	if s := classifyResize(pod); (s == resizeStatusDeferred || s == resizeStatusInfeasible) && noneDecreased(pod, c.desired) {
		r.tracker.keepClock(updated.UID)
	} else {
		r.tracker.clear(updated.UID)
	}

	// Do not trigger fallback on the same cycle as a fresh PATCH: the
	// kubelet has not observed the updated spec yet, so any resize
	// condition or status mismatch on `updated` may belong to the previous
	// generation. Record tracking state and observe kubelet's response on
	// the next poll.
	if act := actuationState(updated, c.desired); act == actuationConfirmed {
		r.tracker.clear(updated.UID)
	} else if status := classifyResize(updated); status != resizeStatusOK {
		switch status {
		case resizeStatusInProgress:
			c.result.InProgress++
		case resizeStatusDeferred:
			c.result.Deferred++
		case resizeStatusInfeasible:
			c.result.Infeasible++
		}
		r.tracker.markNotResized(updated.UID, c.now)
	} else if act == actuationMismatch {
		c.result.ActuationLag++
		r.tracker.markNotResized(updated.UID, c.now)
	} else if act == actuationUnknown {
		c.result.ActuationUnknown++
		r.tracker.clear(updated.UID)
	}
}

// accountNotResized records a not-yet-completed resize state for one pod.
func (c *resizeCycle) accountNotResized(ctx context.Context, pod *v1.Pod, status resizeStatus) {
	switch status {
	case resizeStatusInProgress:
		c.result.InProgress++
	case resizeStatusDeferred:
		c.result.Deferred++
	case resizeStatusInfeasible:
		c.result.Infeasible++
	case resizeStatusRejected:
		// counted as Rejected by noteRejection
	}
	firstSeen := c.resizer.tracker.markNotResized(pod.UID, c.now)
	age := c.now.Sub(firstSeen)
	glog.V(2).Infof("pod=%s/%s resize %s (not resized for %s)", pod.Namespace, pod.Name, status, age)
	c.maybeFallback(ctx, pod, age, status)
}

// yieldToOtherManager handles a pod whose fields cpvpa wants to change were
// last set by someone else, and reports whether to skip the pod.
//
//   - A pod already yielded for the same desired values stays yielded (an
//     admission-webhook entry in either policy, an external resizer under
//     ConflictYield). It leaves the fallback clock.
//   - Once the desired values change, cpvpa takes the fields back once: the
//     entry is dropped and the pod is patched without re-checking ownership.
//   - Otherwise, if another manager owns a differing field, the conflict is
//     recorded and warned about once; ConflictYield skips the pod,
//     ConflictOverride patches it anyway.
func (r *podResizer) yieldToOtherManager(pod *v1.Pod, desired map[string]v1.ResourceRequirements, desiredKey string, result *resizeResult) bool {
	yield := r.onConflict != ConflictOverride
	if e, ok := r.tracker.conflict(pod.UID); ok {
		switch {
		case e.takingBack && e.desiredKey == desiredKey:
			// The take-back PATCH hasn't succeeded yet (conflict, not found,
			// dry-run): keep trying. A successful PATCH ends it.
			return false
		case e.desiredKey != desiredKey && e.manager != admissionManager && yield:
			r.tracker.startTakeBack(pod.UID, e.manager, desiredKey)
			glog.Infof("pod=%s/%s: desired resources changed, taking the fields back from %q once",
				pod.Namespace, pod.Name, e.manager)
			return false
		case e.desiredKey != desiredKey:
			r.tracker.clearConflict(pod.UID)
		case e.manager == admissionManager || yield:
			result.ExternalConflict++
			r.tracker.clearClock(pod.UID)
			return true
		}
	}
	manager, field := externalResizeOwner(pod, desired)
	if manager == "" {
		return false
	}
	result.ExternalConflict++
	if r.tracker.setConflict(pod.UID, manager, desiredKey) {
		action := "leaving it alone until the desired resources change"
		if !yield {
			action = "overriding it (--resize-on-conflict=override)"
		}
		logWarningf("pod=%s/%s: %s was resized by %q (desired %s, pod has %s); %s. "+
			"cpvpa should be the only resizer of the containers it manages",
			pod.Namespace, pod.Name, field, manager, formatResourceRequests(desired), formatPodRequests(pod, desired), action)
	}
	if yield {
		r.tracker.clearClock(pod.UID)
	}
	return yield
}

// externalResizeOwner returns the manager, other than cpvpa, that last set
// one of the pod's resource fields cpvpa wants to change through the resize
// subresource, plus that field, or "" if there is none. Ownership comes from
// managedFields: it is per field, moves to whoever last changed the value,
// and is recorded with subresource "resize" for in-place resizes. Owners
// without that subresource (the pod's creator, e.g. kube-controller-manager)
// set the creation-time values and are not resizers.
func externalResizeOwner(pod *v1.Pod, desired map[string]v1.ResourceRequirements) (manager, field string) {
	type candidate struct {
		path  fieldpath.Path
		label string
	}
	var differing []candidate
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		for _, list := range []struct {
			kind       string
			have, want v1.ResourceList
		}{{"requests", c.Resources.Requests, want.Requests}, {"limits", c.Resources.Limits, want.Limits}} {
			for res, w := range list.want {
				if h, ok := list.have[res]; ok && h.Cmp(w) == 0 {
					continue
				}
				differing = append(differing, candidate{
					path: fieldpath.MakePathOrDie("spec", "containers", fieldpath.KeyByFields("name", c.Name),
						"resources", list.kind, string(res)),
					label: fmt.Sprintf("container %q %s.%s", c.Name, list.kind, res),
				})
			}
		}
	}
	if len(differing) == 0 {
		return "", ""
	}
	for _, mf := range pod.ManagedFields {
		if mf.Subresource != "resize" || mf.Manager == FieldManager || mf.FieldsV1 == nil {
			continue
		}
		set := &fieldpath.Set{}
		if err := set.FromJSON(bytes.NewReader(mf.FieldsV1.Raw)); err != nil {
			continue
		}
		for _, d := range differing {
			if set.Has(d.path) {
				return mf.Manager, d.label
			}
		}
	}
	return "", ""
}

// formatPodRequests renders the pod's current requests for the containers in
// desired, in the same shape as formatResourceRequests.
func formatPodRequests(pod *v1.Pod, desired map[string]v1.ResourceRequirements) string {
	current := make(map[string]v1.ResourceRequirements, len(desired))
	for i := range pod.Spec.Containers {
		if _, managed := desired[pod.Spec.Containers[i].Name]; managed {
			current[pod.Spec.Containers[i].Name] = pod.Spec.Containers[i].Resources
		}
	}
	return formatResourceRequests(current)
}

// hasProtectedConflict reports without side effects whether pod is currently
// yielded to another resizer or an admission webhook, so a workload-wide
// fallback rollout must not replace it.
func (r *podResizer) hasProtectedConflict(pod *v1.Pod, desired map[string]v1.ResourceRequirements, desiredKey string) bool {
	if (pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) || pod.DeletionTimestamp != nil {
		return false
	}
	if _, needsPatch := buildResizePatch(pod, desired); !needsPatch {
		return false
	}
	yield := r.onConflict != ConflictOverride
	if e, ok := r.tracker.conflict(pod.UID); ok {
		switch {
		case e.takingBack && e.desiredKey == desiredKey:
			return false
		case e.desiredKey != desiredKey && e.manager != admissionManager && yield:
			return false
		case e.desiredKey != desiredKey:
			// Stale entry; re-check managedFields below.
		case e.manager == admissionManager || yield:
			return true
		}
	}
	if !yield {
		return false
	}
	manager, _ := externalResizeOwner(pod, desired)
	return manager != ""
}

// hasManagedContainer reports whether pod defines at least one container in
// desired. An older-revision pod missing a renamed container returns false.
func hasManagedContainer(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	for i := range pod.Spec.Containers {
		if _, managed := desired[pod.Spec.Containers[i].Name]; managed {
			return true
		}
	}
	return false
}

// affectedManagedContainersStopped reports whether every managed container in
// pod that would be restarted by applying desired (a changed cpu/memory field
// with RestartContainer policy) is currently not running (e.g. CrashLoopBackOff).
// Unmanaged sidecars and non-restarting containers are ignored.
func affectedManagedContainersStopped(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	statusByName := make(map[string]*v1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		statusByName[cs.Name] = cs
	}
	sawAffected := false
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		affected := false
		for _, resName := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			if resourceDimensionChanged(c.Resources, want, resName) &&
				containerRestartPolicy(c, resName) == v1.RestartContainer {
				affected = true
				break
			}
		}
		if !affected {
			continue
		}
		sawAffected = true
		if cs := statusByName[c.Name]; cs != nil && cs.State.Running != nil {
			return false
		}
	}
	return sawAffected
}

// needsContainerRestart reports whether applying desired to pod changes a cpu
// or memory field whose container resizePolicy requires RestartContainer.
func needsContainerRestart(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		for _, resName := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			if !resourceDimensionChanged(c.Resources, want, resName) {
				continue
			}
			if containerRestartPolicy(c, resName) == v1.RestartContainer {
				return true
			}
		}
	}
	return false
}

func resourceDimensionChanged(have, want v1.ResourceRequirements, name v1.ResourceName) bool {
	if w, ok := want.Requests[name]; ok {
		if h, hok := have.Requests[name]; !hok || h.Cmp(w) != 0 {
			return true
		}
	}
	if w, ok := want.Limits[name]; ok {
		if h, hok := have.Limits[name]; !hok || h.Cmp(w) != 0 {
			return true
		}
	}
	return false
}

func containerRestartPolicy(c *v1.Container, name v1.ResourceName) v1.ResourceResizeRestartPolicy {
	for _, p := range c.ResizePolicy {
		if p.ResourceName == name {
			return p.RestartPolicy
		}
	}
	return v1.NotRequired
}

func podReady(pod *v1.Pod) bool {
	if pod.Status.Phase != v1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodReady {
			return c.Status == v1.ConditionTrue
		}
	}
	return false
}

// podHasUnresolvedRestart reports whether pod has a restart-required resize
// still in flight or pending actuation (including Deferred, which kubelet may
// actuate and restart later). It compares pod.Spec against actual container
// resources rather than `desired`, so a subsequent desired change cannot mask
// an already-submitted resize the kubelet may still actuate. An Infeasible
// PodResizePending (without an actuation error) will not spontaneously
// restart, so it does not block healthy siblings from converging.
func podHasUnresolvedRestart(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	if classifyResize(pod) == resizeStatusInfeasible && !hasActuationError(pod) {
		return false
	}
	statusByName := make(map[string]*v1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		statusByName[cs.Name] = cs
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if _, managed := desired[c.Name]; !managed {
			continue
		}
		cs := statusByName[c.Name]
		for _, resName := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			if containerRestartPolicy(c, resName) != v1.RestartContainer {
				continue
			}
			_, reqSet := c.Resources.Requests[resName]
			_, limSet := c.Resources.Limits[resName]
			if !reqSet && !limSet {
				continue
			}
			if cs == nil || cs.State.Running == nil {
				return true
			}
			if cs.Resources == nil {
				continue // unsupported node; actuationUnknown
			}
			if resourceDimensionChanged(*cs.Resources, c.Resources, resName) {
				return true
			}
		}
	}
	return false
}

// canDisrupt is the single centralized disruption policy gate for a cycle,
// governing RestartContainer resizes, direct fallback evictions/deletes, and
// deferred workload-wide rollouts.
func (c *resizeCycle) canDisrupt(pod *v1.Pod, kind disruptionKind) bool {
	if c.availabilityStale {
		return false
	}
	switch kind {
	case disruptionRestart:
		if c.disrupted > 0 {
			return false
		}
		// When all restart-affected managed containers are already stopped
		// (e.g. CrashLoopBackOff), allow one recovery resize per cycle without
		// requiring healthy siblings so an all-crashing workload can recover.
		if affectedManagedContainersStopped(pod, c.desired) {
			return true
		}
		if c.effectiveReplicas >= 2 {
			allowMissing := c.snap.OrderedReady && !podReady(pod)
			return canDisruptPodWithOptions(pod, c.activePods, c.effectiveReplicas, c.desired, allowMissing)
		}
		return true

	case disruptionDirectEvict:
		if c.evicted >= c.resizer.fallbackConfig.MaxPodsPerCycle || c.disrupted > c.evicted {
			return false
		}
		if !c.snap.NodeBound && c.effectiveReplicas >= 2 {
			if c.disrupted > 0 {
				return false
			}
			allowMissing := c.snap.OrderedReady && !podReady(pod)
			if !canDisruptPodWithOptions(pod, c.activePods, c.effectiveReplicas, c.desired, allowMissing) {
				glog.V(2).Infof("deferring direct fallback eviction for pod=%s/%s until siblings are ready",
					pod.Namespace, pod.Name)
				return false
			}
		}
		return true

	case disruptionRollout:
		if c.disrupted > 0 {
			glog.V(2).Infof("deferring workload rollout: another disruptive action already ran this cycle")
			return false
		}
		// Do not start a workload-wide rollout while a sibling pod still has an
		// unresolved restart-required resize from a previous cycle (e.g. Deferred).
		triggering := make(map[types.UID]bool, len(c.pendingRollout))
		for _, pr := range c.pendingRollout {
			triggering[pr.pod.UID] = true
		}
		for i := range c.activePods {
			p := &c.activePods[i]
			if (p.Status.Phase != v1.PodRunning && p.Status.Phase != v1.PodPending) || p.DeletionTimestamp != nil {
				continue
			}
			if triggering[p.UID] {
				continue
			}
			if podHasUnresolvedRestart(p, c.desired) {
				glog.V(2).Infof("deferring workload rollout: sibling pod=%s/%s has an unresolved restart-required resize",
					p.Namespace, p.Name)
				return false
			}
		}
		return true
	}
	return false
}

// canDisruptPodWithOptions reports whether disrupting pod preserves sibling
// availability on a multi-replica workload: no pod is terminating, desired
// replica count is present (unless allowMissingReplicas is set for recovering
// an already-unready pod on an OrderedReady OnDelete StatefulSet), and every
// other active replica is Ready with no unresolved restart-required resize.
func canDisruptPodWithOptions(pod *v1.Pod, pods []v1.Pod, effectiveReplicas int32, desired map[string]v1.ResourceRequirements, allowMissingReplicas bool) bool {
	if effectiveReplicas < 2 {
		return true
	}
	if !allowMissingReplicas && len(pods) < int(effectiveReplicas) {
		return false
	}
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil {
			return false
		}
		if p.UID == pod.UID {
			continue
		}
		if !podReady(p) || podHasUnresolvedRestart(p, desired) {
			return false
		}
	}
	return true
}

// noteRejection accounts for one pod whose resize is rejected: it records
// the rejection (it is the only caller of setRejection, so the once-per-(pod,
// reason) warning fires exactly once), counts it, and feeds the pod to the
// fallback clock with resizeStatusRejected. That status is deliberately not
// Infeasible: a rejection says nothing about whether the new size fits the
// node, so the node-bound guard must not block recreation for it.
func (c *resizeCycle) noteRejection(ctx context.Context, pod *v1.Pod, reason resizeRejection, cause string) {
	c.result.Rejected++
	if reason == rejectNodeUnsupported {
		c.result.Unsupported++
	}
	if c.resizer.tracker.setRejection(pod.UID, reason, c.desiredKey) {
		if cause != "" {
			defer logWarningf("pod=%s/%s resize rejected by the API server: %s", pod.Namespace, pod.Name, cause)
		}
		if reason == rejectNodeUnsupported {
			logWarningf("pod=%s/%s on node %q cannot resize in place: kubelet has no InPlacePodVerticalScaling support",
				pod.Namespace, pod.Name, pod.Spec.NodeName)
		} else if reason.podStable() {
			logWarningf("pod=%s/%s resize permanently rejected (%s); skipping /resize patches for it",
				pod.Namespace, pod.Name, reason)
		} else {
			logWarningf("pod=%s/%s resize rejected (%s); skipping /resize patches for it until the desired resources change",
				pod.Namespace, pod.Name, reason)
		}
	}
	c.accountNotResized(ctx, pod, resizeStatusRejected)
}

// hasActuationError reports whether the kubelet reported a resize actuation
// error (PodResizeInProgress with reason Error). The pod's current allocation
// already fits its node, so recreating a node-bound pod is safe in that case.
func hasActuationError(pod *v1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodResizeInProgress && c.Status == v1.ConditionTrue && c.Reason == v1.PodReasonError {
			return true
		}
	}
	return false
}

// formatResourceRequests renders the desired per-container requests compactly
// for warning logs, e.g. "main: cpu=200m memory=256Mi".
func formatResourceRequests(desired map[string]v1.ResourceRequirements) string {
	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			if q, ok := desired[name].Requests[res]; ok {
				parts = append(parts, fmt.Sprintf("%s: %s=%s", name, res, q.String()))
			}
		}
	}
	return strings.Join(parts, ", ")
}

// hasRunningContainer reports whether at least one of the pod's containers
// is running.
func hasRunningContainer(pod *v1.Pod) bool {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].State.Running != nil {
			return true
		}
	}
	return false
}

// noneDecreased reports whether, for every container and resource cpvpa
// manages, the desired request and limit are at least the pod's current
// spec value (a value the pod does not set yet counts as an increase).
func noneDecreased(pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		for _, pair := range []struct{ have, want v1.ResourceList }{
			{c.Resources.Requests, want.Requests},
			{c.Resources.Limits, want.Limits},
		} {
			for name, w := range pair.want {
				if h, ok := pair.have[name]; ok && w.Cmp(h) < 0 {
					return false
				}
			}
		}
	}
	return true
}

// unschedulableReason reports whether the scheduler marked a not yet
// scheduled pod Unschedulable, with its message.
func unschedulableReason(pod *v1.Pod) (string, bool) {
	if pod.Spec.NodeName != "" {
		return "", false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodScheduled && c.Status == v1.ConditionFalse && c.Reason == v1.PodReasonUnschedulable {
			return c.Message, true
		}
	}
	return "", false
}

// hasStartedBefore reports whether any container of the pod has run before
// (restarted, or has a terminated last state) — e.g. a crash-looping pod
// caught between restarts.
func hasStartedBefore(pod *v1.Pod) bool {
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.RestartCount > 0 || cs.LastTerminationState.Terminated != nil {
			return true
		}
	}
	return false
}

// resourcesKey renders desired resources (requests and limits, every
// container) as a deterministic string, used to tell whether a recorded
// desired-dependent rejection still applies.
func resourcesKey(desired map[string]v1.ResourceRequirements) string {
	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	list := func(tag string, rl v1.ResourceList) {
		keys := make([]string, 0, len(rl))
		for k := range rl {
			keys = append(keys, string(k))
		}
		sort.Strings(keys)
		for _, k := range keys {
			q := rl[v1.ResourceName(k)]
			fmt.Fprintf(&b, "%s.%s=%s,", tag, k, q.String())
		}
	}
	for _, name := range names {
		b.WriteString(name)
		b.WriteByte('{')
		list("req", desired[name].Requests)
		list("lim", desired[name].Limits)
		b.WriteString("};")
	}
	return b.String()
}

// resizeSupportedOnNode mirrors the API server's isPodResizeRequestSupported:
// the kubelet advertises InPlacePodVerticalScaling by reporting
// status.containerStatuses[].resources on running containers. Callers must
// ensure at least one container is running first.
func resizeSupportedOnNode(pod *v1.Pod) bool {
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.State.Running != nil {
			return cs.Resources != nil
		}
	}
	return true
}

// precheckResize replicates the API server's permanent /resize rejections
// (ValidatePodResize) locally, so a doomed PATCH is not sent every poll.
// Anything it rejects that we fail to predict is still handled by the
// Invalid-response path.
func precheckResize(pod *v1.Pod, desired map[string]v1.ResourceRequirements) (resizeRejection, bool) {
	if pod.Spec.Resources != nil {
		return rejectPodLevel, true
	}
	if _, isMirror := pod.Annotations[v1.MirrorPodAnnotationKey]; isMirror {
		return rejectStaticPod, true
	}
	if pod.Spec.OS != nil && pod.Spec.OS.Name == v1.Windows {
		return rejectWindows, true
	}
	if !resizeSupportedOnNode(pod) {
		return rejectNodeUnsupported, true
	}
	if RequestAboveLimit(containerResources(pod.Spec.Containers), desired) != "" {
		return rejectAboveLimit, true
	}
	// The QoS class counts init containers too (unchanged by a resize). The
	// API server compares the new class with the pod's recorded one.
	oldQoS := pod.Status.QOSClass
	if oldQoS == "" {
		oldQoS = podQoS(append(append([]v1.Container{}, pod.Spec.InitContainers...), pod.Spec.Containers...))
	}
	if oldQoS != podQoS(append(append([]v1.Container{}, pod.Spec.InitContainers...), mergedContainers(pod, desired)...)) {
		return rejectQoSChange, true
	}
	return "", false
}

// replacementFits applies the scheduler's resource fit check (cpu and
// memory) to a replacement for pod at the desired size on pod's node: the
// node's allocatable minus the requests of the other non-terminal pods
// there must cover the replacement's requests. A negative answer is
// remembered for one grace period per desired value, so a pod skipped every
// poll costs no API calls.
func (r *podResizer) replacementFits(ctx context.Context, pod *v1.Pod, tmpl *v1.PodSpec, desired map[string]v1.ResourceRequirements, now time.Time) (bool, string, error) {
	key := resourcesKey(desired)
	if detail, ok := r.tracker.cachedNoFit(pod.UID, key, now, r.fallbackConfig.GracePeriod); ok {
		return false, detail, nil
	}
	node, err := r.clientset.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
	if err != nil {
		return false, "", err
	}
	others, err := r.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + pod.Spec.NodeName + ",status.phase!=Succeeded,status.phase!=Failed",
	})
	if err != nil {
		return false, "", err
	}
	used := v1.ResourceList{}
	for i := range others.Items {
		if others.Items[i].UID != pod.UID {
			addResourceList(used, otherPodRequests(&others.Items[i]))
		}
	}
	need := replacementPodRequests(pod, tmpl, desired)
	if fits, detail := checkNodeFit(node, used, need); !fits {
		r.tracker.setNoFit(pod.UID, key, now, detail)
		return false, detail, nil
	}
	return true, "", nil
}

func checkNodeFit(node *v1.Node, used, need v1.ResourceList) (bool, string) {
	for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		alloc, ok := node.Status.Allocatable[res]
		if !ok {
			if n := need[res]; n.Sign() > 0 {
				return false, fmt.Sprintf("node %q is missing allocatable %s", node.Name, res)
			}
			continue
		}
		total := used[res].DeepCopy()
		total.Add(need[res])
		if total.Cmp(alloc) > 0 {
			free := alloc.DeepCopy()
			free.Sub(used[res])
			n := need[res]
			return false, fmt.Sprintf("the replacement would not fit node %q: it requests %s=%s, %s is free (allocatable %s)",
				node.Name, res, n.String(), free.String(), alloc.String())
		}
	}
	return true, ""
}

// checkDaemonSetFleetFit verifies before a RollingUpdate DaemonSet template
// rollout that every active owned pod's replacement fits its node. Instead of
// issuing 2 API calls per node (which hits client-go's default rate limit on
// larger clusters), it builds one paginated cycle-local snapshot of nodes and
// non-terminal pods and evaluates every replacement in memory.
func (c *resizeCycle) checkDaemonSetFleetFit(ctx context.Context) string {
	if c.fleetChecked {
		return c.fleetReason
	}
	c.fleetChecked = true
	r := c.resizer

	// Fast path: check cached negative fit entries and missing node names
	// before making any API calls.
	ownedUIDs := make(map[types.UID]bool, len(c.activePods))
	for i := range c.activePods {
		p := &c.activePods[i]
		if (p.Status.Phase != v1.PodRunning && p.Status.Phase != v1.PodPending) || p.DeletionTimestamp != nil {
			continue
		}
		if p.Spec.NodeName == "" {
			c.fleetReason = fmt.Sprintf("pod %s/%s has no assigned node yet", p.Namespace, p.Name)
			return c.fleetReason
		}
		if detail, ok := r.tracker.cachedNoFit(p.UID, c.desiredKey, c.now, r.fallbackConfig.GracePeriod); ok {
			c.fleetReason = detail
			return c.fleetReason
		}
		ownedUIDs[p.UID] = true
	}

	const pageLimit = 500
	nodesByName := make(map[string]*v1.Node)
	var cont string
	for {
		list, err := r.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{
			Limit:    pageLimit,
			Continue: cont,
		})
		if err != nil {
			c.fleetReason = fmt.Sprintf("could not list nodes for fleet fit check: %v", err)
			return c.fleetReason
		}
		for i := range list.Items {
			n := list.Items[i]
			nodesByName[n.Name] = &n
		}
		if list.Continue == "" {
			break
		}
		cont = list.Continue
	}

	nodeUsed := make(map[string]v1.ResourceList)
	ownedContrib := make(map[types.UID]v1.ResourceList, len(ownedUIDs))
	cont = ""
	for {
		list, err := r.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
			FieldSelector: "status.phase!=Succeeded,status.phase!=Failed",
			Limit:         pageLimit,
			Continue:      cont,
		})
		if err != nil {
			c.fleetReason = fmt.Sprintf("could not list pods for fleet fit check: %v", err)
			return c.fleetReason
		}
		for i := range list.Items {
			p := &list.Items[i]
			if p.Spec.NodeName == "" {
				continue
			}
			req := otherPodRequests(p)
			if nodeUsed[p.Spec.NodeName] == nil {
				nodeUsed[p.Spec.NodeName] = v1.ResourceList{}
			}
			addResourceList(nodeUsed[p.Spec.NodeName], req)
			if ownedUIDs[p.UID] {
				ownedContrib[p.UID] = req
			}
		}
		if list.Continue == "" {
			break
		}
		cont = list.Continue
	}

	for i := range c.activePods {
		p := &c.activePods[i]
		if !ownedUIDs[p.UID] {
			continue
		}
		node := nodesByName[p.Spec.NodeName]
		if node == nil {
			c.fleetReason = fmt.Sprintf("could not find node %q in cluster node list", p.Spec.NodeName)
			return c.fleetReason
		}
		used := v1.ResourceList{}
		if total := nodeUsed[p.Spec.NodeName]; total != nil {
			addResourceList(used, total)
		}
		if self := ownedContrib[p.UID]; self != nil {
			for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
				if q, ok := self[res]; ok {
					cur := used[res].DeepCopy()
					cur.Sub(q)
					used[res] = cur
				}
			}
		}
		need := replacementPodRequests(p, c.snap.TemplatePodSpec, c.desired)
		if fits, detail := checkNodeFit(node, used, need); !fits {
			r.tracker.setNoFit(p.UID, c.desiredKey, c.now, detail)
			c.fleetReason = detail
			return c.fleetReason
		}
	}
	return ""
}

// replacementPodRequests computes the cpu/memory requests of the replacement
// pod that will be created for pod: it starts from the current workload
// template (merged with cpvpa's desired resources) so new sidecars, updated
// unmanaged containers, init containers, and pod-level requests are accounted
// for, while conservatively preserving any admission-injected containers,
// admission-defaulted requests (e.g. namespace LimitRange), or runtime overhead
// present only on the live pod.
func replacementPodRequests(pod *v1.Pod, tmpl *v1.PodSpec, desired map[string]v1.ResourceRequirements) v1.ResourceList {
	if tmpl == nil {
		spec := pod.Spec
		spec.InitContainers = fillDefaultContainerRequests(pod.Spec.InitContainers, nil)
		ctrs := fillDefaultContainerRequests(mergedContainers(pod, desired), nil)
		defaultPodLevelRequests(&spec, ctrs)
		return podRequests(&spec, ctrs)
	}
	spec := *tmpl
	// Step 1: Apply Kubernetes Pod creation defaulting on the replacement
	// template alone (merged with desired resources) before incorporating
	// live-pod requests, so requests removed in a newer template revision
	// cannot suppress pod-level limit defaulting.
	tmplCtrs := fillDefaultContainerRequests(mergedContainerSlice(tmpl.Containers, desired), nil)
	spec.InitContainers = fillDefaultContainerRequests(tmpl.InitContainers, nil)
	defaultPodLevelRequests(&spec, tmplCtrs)

	// Step 2: Conservatively incorporate admission-defaulted live requests
	// (e.g. namespace LimitRange) and live-only injected containers/overhead.
	tmplNames := make(map[string]bool, len(tmplCtrs))
	for i := range tmplCtrs {
		tmplNames[tmplCtrs[i].Name] = true
	}
	ctrs := append([]v1.Container(nil), tmplCtrs...)
	liveAppReqs := make(map[string]v1.ResourceList, len(pod.Spec.Containers))
	for i := range pod.Spec.Containers {
		liveAppReqs[pod.Spec.Containers[i].Name] = pod.Spec.Containers[i].Resources.Requests
		if !tmplNames[pod.Spec.Containers[i].Name] {
			ctrs = append(ctrs, pod.Spec.Containers[i])
		}
	}
	initNames := make(map[string]bool, len(spec.InitContainers))
	for i := range spec.InitContainers {
		initNames[spec.InitContainers[i].Name] = true
	}
	// Preserve conservative initialization ordering for admission-injected
	// native sidecars (initContainers with restartPolicy=Always): prepending
	// live-only restartable sidecars before template init containers ensures
	// they count alongside subsequent ordinary init containers, matching
	// webhooks that inject sidecars ahead of setup init containers.
	var injectedSidecars, otherInjected []v1.Container
	liveInitReqs := make(map[string]v1.ResourceList, len(pod.Spec.InitContainers))
	for i := range pod.Spec.InitContainers {
		ctr := pod.Spec.InitContainers[i]
		liveInitReqs[ctr.Name] = ctr.Resources.Requests
		if initNames[ctr.Name] {
			continue
		}
		if ctr.RestartPolicy != nil && *ctr.RestartPolicy == v1.ContainerRestartPolicyAlways {
			injectedSidecars = append(injectedSidecars, ctr)
		} else {
			otherInjected = append(otherInjected, ctr)
		}
	}
	inits := make([]v1.Container, 0, len(injectedSidecars)+len(spec.InitContainers)+len(otherInjected))
	inits = append(inits, injectedSidecars...)
	inits = append(inits, spec.InitContainers...)
	inits = append(inits, otherInjected...)
	spec.InitContainers = fillDefaultContainerRequests(inits, liveInitReqs)
	ctrs = fillDefaultContainerRequests(ctrs, liveAppReqs)
	if len(spec.Overhead) == 0 && len(pod.Spec.Overhead) > 0 {
		spec.Overhead = pod.Spec.Overhead
	}
	return podRequests(&spec, ctrs)
}

// defaultPodLevelRequests mirrors Kubernetes Pod creation defaulting for
// pod-level resources (pkg/apis/core/v1/defaults.go): when spec.Resources sets
// a cpu or memory limit without an explicit pod-level request and no regular
// or init container specifies a request for that resource, Kubernetes defaults
// the pod-level request to that pod-level limit.
func defaultPodLevelRequests(spec *v1.PodSpec, containers []v1.Container) {
	if spec.Resources == nil || len(spec.Resources.Limits) == 0 {
		return
	}
	hasContainerReq := func(name v1.ResourceName) bool {
		for i := range containers {
			if _, ok := containers[i].Resources.Requests[name]; ok {
				return true
			}
		}
		for i := range spec.InitContainers {
			if _, ok := spec.InitContainers[i].Resources.Requests[name]; ok {
				return true
			}
		}
		return false
	}
	var reqs v1.ResourceList
	for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		if _, exists := spec.Resources.Requests[name]; exists {
			continue
		}
		limit, exists := spec.Resources.Limits[name]
		if !exists || hasContainerReq(name) {
			continue
		}
		if reqs == nil {
			reqs = make(v1.ResourceList, len(spec.Resources.Requests)+2)
			for k, v := range spec.Resources.Requests {
				reqs[k] = v.DeepCopy()
			}
		}
		reqs[name] = limit.DeepCopy()
	}
	if reqs != nil {
		resCopy := *spec.Resources
		resCopy.Requests = reqs
		spec.Resources = &resCopy
	}
}

// fillDefaultContainerRequests normalizes replacement container cpu/memory
// requests with the following precedence:
//  1. Explicit template / desired request.
//  2. Container limit (mirroring Kubernetes Pod creation defaulting in
//     pkg/apis/core/v1/defaults.go).
//  3. Matching live pod container request (conservatively preserving requests
//     defaulted on admission, e.g. by a namespace LimitRange, when the template
//     leaves a dimension unspecified).
func fillDefaultContainerRequests(containers []v1.Container, liveRequests map[string]v1.ResourceList) []v1.Container {
	out := make([]v1.Container, len(containers))
	for i := range containers {
		c := containers[i]
		liveReqs := liveRequests[c.Name]
		if len(c.Resources.Limits) > 0 || len(liveReqs) > 0 {
			var reqs v1.ResourceList
			for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
				if _, exists := c.Resources.Requests[name]; exists {
					continue
				}
				var fallback resource.Quantity
				var ok bool
				if limit, exists := c.Resources.Limits[name]; exists {
					fallback, ok = limit, true
				} else if liveQ, exists := liveReqs[name]; exists {
					fallback, ok = liveQ, true
				}
				if ok {
					if reqs == nil {
						reqs = make(v1.ResourceList, len(c.Resources.Requests)+2)
						for k, v := range c.Resources.Requests {
							reqs[k] = v.DeepCopy()
						}
					}
					reqs[name] = fallback.DeepCopy()
				}
			}
			if reqs != nil {
				c.Resources.Requests = reqs
			}
		}
		out[i] = c
	}
	return out
}

// otherPodRequests returns an existing peer pod's effective cpu/memory
// requests as the scheduler counts them during in-place resizes: for each
// container, the maximum of spec requests, status.allocatedResources, and
// status.resources.requests; separate steady-state and init-phase accumulators;
// pod-level requests (including status.allocatedResources and status.resources)
// when larger; plus pod overhead.
func otherPodRequests(pod *v1.Pod) v1.ResourceList {
	appStatus := make(map[string]*v1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		appStatus[cs.Name] = cs
	}
	initStatus := make(map[string]*v1.ContainerStatus, len(pod.Status.InitContainerStatuses))
	for i := range pod.Status.InitContainerStatuses {
		cs := &pod.Status.InitContainerStatuses[i]
		initStatus[cs.Name] = cs
	}
	var podStatusReqs v1.ResourceList
	if pod.Status.Resources != nil {
		podStatusReqs = pod.Status.Resources.Requests
	}
	return computePodRequests(&pod.Spec, pod.Spec.Containers, appStatus, initStatus, pod.Status.AllocatedResources, podStatusReqs)
}

func computePodRequests(
	spec *v1.PodSpec,
	containers []v1.Container,
	appStatus, initStatus map[string]*v1.ContainerStatus,
	podAllocated, podStatusReqs v1.ResourceList,
) v1.ResourceList {
	// Accumulate steady-state (app containers + all restartable sidecars)
	// separately from initialization peaks (ordinary init container + sidecars
	// started before it), then take the per-resource maximum after the loop —
	// matching upstream k8s.io/component-helpers/resource.
	steady := v1.ResourceList{}
	for i := range containers {
		c := &containers[i]
		addResourceList(steady, effectiveContainerRequests(c, appStatus[c.Name]))
	}
	runningSidecars := v1.ResourceList{}
	initPeak := v1.ResourceList{}
	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		eff := effectiveContainerRequests(c, initStatus[c.Name])
		if c.RestartPolicy != nil && *c.RestartPolicy == v1.ContainerRestartPolicyAlways {
			addResourceList(steady, eff)
			addResourceList(runningSidecars, eff)
			continue
		}
		peak := runningSidecars.DeepCopy()
		addResourceList(peak, eff)
		maxIntoResourceList(initPeak, peak)
	}
	out := steady
	maxIntoResourceList(out, initPeak)
	if spec.Resources != nil {
		maxIntoResourceList(out, spec.Resources.Requests)
	}
	if podAllocated != nil {
		maxIntoResourceList(out, podAllocated)
	}
	if podStatusReqs != nil {
		maxIntoResourceList(out, podStatusReqs)
	}
	addResourceList(out, spec.Overhead)
	return out
}

func effectiveContainerRequests(c *v1.Container, cs *v1.ContainerStatus) v1.ResourceList {
	out := v1.ResourceList{}
	for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		var maxQ resource.Quantity
		has := false
		consider := func(rl v1.ResourceList) {
			if q, ok := rl[res]; ok {
				if !has || q.Cmp(maxQ) > 0 {
					maxQ = q
					has = true
				}
			}
		}
		consider(c.Resources.Requests)
		if cs != nil {
			consider(cs.AllocatedResources)
			if cs.Resources != nil {
				consider(cs.Resources.Requests)
			}
		}
		if has {
			out[res] = maxQ
		}
	}
	return out
}

func maxIntoResourceList(into, candidate v1.ResourceList) {
	for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		if q, ok := candidate[res]; ok {
			if cur, cok := into[res]; !cok || q.Cmp(cur) > 0 {
				into[res] = q
			}
		}
	}
}

// podRequests returns a pod's effective cpu/memory requests as the
// scheduler counts them, with containers in place of spec.Containers.
func podRequests(spec *v1.PodSpec, containers []v1.Container) v1.ResourceList {
	return computePodRequests(spec, containers, nil, nil, nil, nil)
}

func addResourceList(into, add v1.ResourceList) {
	for _, res := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
		if q, ok := add[res]; ok {
			cur := into[res]
			cur.Add(q)
			into[res] = cur
		}
	}
}

// mergedContainers returns the pod's containers with `desired` resource keys
// overridden, i.e. what the pod spec would look like after the resize. Only
// containers and resource keys cpvpa manages change.
func mergedContainers(pod *v1.Pod, desired map[string]v1.ResourceRequirements) []v1.Container {
	return mergedContainerSlice(pod.Spec.Containers, desired)
}

func mergedContainerSlice(containers []v1.Container, desired map[string]v1.ResourceRequirements) []v1.Container {
	out := make([]v1.Container, len(containers))
	for i := range containers {
		c := containers[i]
		if want, managed := desired[c.Name]; managed {
			c.Resources.Requests = mergeResourceList(c.Resources.Requests, want.Requests)
			c.Resources.Limits = mergeResourceList(c.Resources.Limits, want.Limits)
		}
		out[i] = c
	}
	return out
}

func mergeResourceList(have, want v1.ResourceList) v1.ResourceList {
	if len(want) == 0 {
		return have
	}
	out := make(v1.ResourceList, len(have)+len(want))
	for k, v := range have {
		out[k] = v
	}
	for k, v := range want {
		out[k] = v
	}
	return out
}

// RequestAboveLimit merges desired over current per container (requests and
// limits alike; desired wins) and returns a description of the first managed
// container resource, in sorted order, whose merged request exceeds its
// merged limit, or "" if there is none. The API server rejects such values
// for the template and /resize alike. current may be nil to check desired on
// its own.
func RequestAboveLimit(current, desired map[string]v1.ResourceRequirements) string {
	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		reqs := mergeResourceList(current[name].Requests, desired[name].Requests)
		lims := mergeResourceList(current[name].Limits, desired[name].Limits)
		resNames := make([]string, 0, len(reqs))
		for res := range reqs {
			resNames = append(resNames, string(res))
		}
		sort.Strings(resNames)
		for _, res := range resNames {
			r := reqs[v1.ResourceName(res)]
			if l, ok := lims[v1.ResourceName(res)]; ok && r.Cmp(l) > 0 {
				return fmt.Sprintf("container %q request %s=%s above its limit %s", name, res, r.String(), l.String())
			}
		}
	}
	return ""
}

// podQoS computes a QoS class over the given containers (cpu and memory)
// following the upstream algorithm: Guaranteed when every container sets
// cpu+memory requests equal to limits, BestEffort when nothing is set,
// Burstable otherwise. Callers pass init containers too, as upstream does.
func podQoS(containers []v1.Container) v1.PodQOSClass {
	requests, limits := 0, 0
	isGuaranteed := true
	for i := range containers {
		c := &containers[i]
		for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			req, reqOK := c.Resources.Requests[name]
			lim, limOK := c.Resources.Limits[name]
			if reqOK {
				requests++
			}
			if limOK {
				limits++
			}
			if !reqOK || !limOK || req.Cmp(lim) != 0 {
				isGuaranteed = false
			}
		}
	}
	if requests == 0 && limits == 0 {
		return v1.PodQOSBestEffort
	}
	if isGuaranteed {
		return v1.PodQOSGuaranteed
	}
	return v1.PodQOSBurstable
}

// rejectionReasonFromError maps an API Invalid (422) response onto a
// rejection reason, mirroring ValidatePodResize's messages, and returns the
// API server's messages joined for logging. Unrecognized causes map to
// rejectInvalidOther.
func rejectionReasonFromError(err error) (resizeRejection, string) {
	statusErr, ok := err.(apierrors.APIStatus)
	if !ok {
		return rejectInvalidOther, err.Error()
	}
	st := statusErr.Status()
	msgs := make([]string, 0, 1)
	if st.Message != "" {
		msgs = append(msgs, st.Message)
	}
	if st.Details != nil {
		for _, c := range st.Details.Causes {
			if c.Message != "" {
				msgs = append(msgs, c.Message)
			}
		}
	}
	cause := strings.Join(msgs, "; ")
	if cause == "" {
		cause = err.Error()
	}
	for _, m := range msgs {
		switch {
		case strings.Contains(m, "without support for resize"):
			return rejectNodeUnsupported, cause
		case strings.Contains(m, "QOS Class may not change"):
			return rejectQoSChange, cause
		case strings.Contains(m, "less than or equal to"):
			return rejectAboveLimit, cause
		}
	}
	return rejectInvalidOther, cause
}

// isUIDImmutableError reports whether err is a 422 Invalid response caused by
// a metadata.uid immutability precondition mismatch (the pod was deleted and
// recreated under the same name between LIST and PATCH).
func isUIDImmutableError(err error) bool {
	if !apierrors.IsInvalid(err) {
		return false
	}
	statusErr, ok := err.(apierrors.APIStatus)
	if !ok {
		return false
	}
	st := statusErr.Status()
	if strings.Contains(st.Message, "metadata.uid") && strings.Contains(st.Message, "immutable") {
		return true
	}
	if st.Details != nil {
		for _, c := range st.Details.Causes {
			if c.Field == "metadata.uid" || (strings.Contains(c.Message, "metadata.uid") && strings.Contains(c.Message, "immutable")) {
				return true
			}
		}
	}
	return false
}

// maybeFallback handles the InPlaceOrRecreate fallback for one not-resized pod.
func (c *resizeCycle) maybeFallback(ctx context.Context, pod *v1.Pod, age time.Duration, status resizeStatus) {
	r := c.resizer
	if r.resizeMode != ResizeModeInPlaceOrRecreate || age < r.fallbackConfig.GracePeriod {
		return
	}
	// Node-bound targets (DaemonSets): a disrupted pod is recreated on the
	// same node, so a Deferred/Infeasible resize would only replace a working
	// agent with a Pending twin. Actuation errors are exempt — the pod's
	// current allocation already fits the node, so the replacement can start.
	// Rejections (resizeStatusRejected, e.g. a kubelet without in-place
	// support) carry no fit signal: recreation is the only way such a pod
	// converges, so it is allowed when the replacement fits (checked below).
	if c.snap.NodeBound && (status == resizeStatusDeferred ||
		(status == resizeStatusInfeasible && !hasActuationError(pod))) {
		c.result.FallbackSkippedNodeBound++
		if r.tracker.firstWarning(pod.UID, "fallback-skip") {
			msg := fmt.Sprintf("pod=%s/%s on node-bound target: not recreating %s pod on node %q — "+
				"the replacement would ask the same node for the same resources (desired %s) and stay Pending",
				pod.Namespace, pod.Name, status, pod.Spec.NodeName, formatResourceRequests(c.desired))
			if node, err := r.clientset.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{}); err == nil {
				msg += fmt.Sprintf("; node allocatable: cpu=%s memory=%s",
					node.Status.Allocatable.Cpu().String(), node.Status.Allocatable.Memory().String())
			}
			glog.Error(msg)
		}
		return
	}

	switch c.snap.strategyForPod(pod, c.desired) {
	case replacementBlocked:
		// A paused Deployment or a partitioned StatefulSet would recreate the
		// pod from the old template. Leave it to whoever paused/partitioned it.
		c.result.FallbackSkippedOldSize++
		if r.tracker.firstWarning(pod.UID, "fallback-skip") {
			logWarningf("pod=%s/%s not resized for %s, but not recreating it: the target is paused or partitioned, "+
				"so its controller would recreate it at the old size (desired %s)",
				pod.Namespace, pod.Name, age, formatResourceRequests(c.desired))
		}
		return

	case replacementRollout:
		if r.dryRun {
			glog.Infof("dry-run: would fall back (recreate/delete) pod=%s/%s (not resized for %s)",
				pod.Namespace, pod.Name, age)
			return
		}
		// Defer workload-wide template rollout until after all pods in this
		// cycle have been processed (see executePendingRollout).
		c.pendingRollout = append(c.pendingRollout, pendingRollout{pod: pod, age: age})
		return

	case replacementDirect:
		if !c.snap.SelfHealing && c.snap.TemplateSyncFailed {
			// Initial template sync already failed earlier in this cycle: do
			// not retry the template PATCH or disrupt pods based on a
			// pre-retry fit check; the next poll will sync and re-evaluate.
			glog.V(2).Infof("deferring direct fallback for pod=%s/%s: template sync failed earlier this cycle",
				pod.Namespace, pod.Name)
			return
		}
		// Any direct disruption of a node-bound pod (OnDelete DaemonSet) is
		// only safe if the replacement fits on the same node.
		if c.snap.NodeBound {
			if c.evicted >= r.fallbackConfig.MaxPodsPerCycle {
				return // can't disrupt it this cycle anyway; don't spend API calls
			}
			reason := ""
			if fits, detail, err := r.replacementFits(ctx, pod, c.snap.TemplatePodSpec, c.desired, c.now); err != nil {
				reason = fmt.Sprintf("could not check that the replacement fits node %q: %v", pod.Spec.NodeName, err)
			} else if !fits {
				reason = detail
			}
			if reason != "" {
				c.result.FallbackSkippedNodeBound++
				if r.tracker.firstWarning(pod.UID, "fallback-skip") {
					logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
						pod.Namespace, pod.Name, age, reason, formatResourceRequests(c.desired))
				}
				return
			}
		}
		if r.dryRun {
			glog.Infof("dry-run: would fall back (recreate/delete) pod=%s/%s (not resized for %s)",
				pod.Namespace, pod.Name, age)
			return
		}
		if !c.canDisrupt(pod, disruptionDirectEvict) {
			return
		}
		if !c.snap.SelfHealing {
			// Non-self-healing targets: ensure the template is updated before
			// disrupting the pod. Reserve the disruption slot before calling
			// ensureTemplate so an ambiguous template failure does not leave
			// disruption budget available to later pods.
			prevSpec := c.snap.TemplatePodSpec
			c.disrupted++
			if _, err := c.ensureTemplate(ctx); err != nil {
				glog.Errorf("fallback: template patch failed, not recreating pod=%s/%s this cycle: %v",
					pod.Namespace, pod.Name, err)
				c.result.Errors++
				return
			}
			// Template update succeeded for a non-self-healing target (does not
			// roll pods on its own); release before reserving for eviction below.
			c.disrupted--
			// If ensureTemplate returned a different persisted template spec
			// (e.g. admission added a sidecar when called outside UpdateResources),
			// re-verify node fit before disrupting a node-bound pod.
			if c.snap.NodeBound && c.snap.TemplatePodSpec != prevSpec {
				reason := ""
				if fits, detail, err := r.replacementFits(ctx, pod, c.snap.TemplatePodSpec, c.desired, c.now); err != nil {
					reason = fmt.Sprintf("could not check that the replacement fits node %q: %v", pod.Spec.NodeName, err)
				} else if !fits {
					reason = detail
				}
				if reason != "" {
					c.result.FallbackSkippedNodeBound++
					if r.tracker.firstWarning(pod.UID, "fallback-skip") {
						logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
							pod.Namespace, pod.Name, age, reason, formatResourceRequests(c.desired))
					}
					return
				}
			}
		}
		c.disruptPod(ctx, pod, age)
	}
}

// disruptPod reserves a disruption slot and executes the configured eviction or
// deletion for pod.
func (c *resizeCycle) disruptPod(ctx context.Context, pod *v1.Pod, age time.Duration) {
	r := c.resizer
	// Reserve the disruption slot before sending the eviction/delete request;
	// only release it on a definitive PDB rejection (429 TooManyRequests).
	c.disrupted++
	var err error
	if r.fallbackConfig.DisruptionMethod == FallbackDisruptionEviction {
		err = r.evictForFallback(ctx, pod)
	} else {
		err = r.deleteForFallback(ctx, pod)
	}
	if err != nil {
		if apierrors.IsTooManyRequests(err) {
			c.disrupted--
			// PDB blocked the eviction. Keep the tracker entry, do NOT consume
			// MaxPodsPerCycle budget, and record blocked count.
			c.result.EvictionBlocked++
			firstBlocked := r.tracker.markEvictionBlocked(pod.UID, c.now)
			blockedAge := c.now.Sub(firstBlocked)
			if blockedAge > 3*r.fallbackConfig.GracePeriod {
				glog.Errorf("eviction blocked for pod=%s/%s by PDB for longer than %s; manual intervention may be needed",
					pod.Namespace, pod.Name, blockedAge)
			} else {
				glog.V(2).Infof("eviction blocked for pod=%s/%s by PDB (blocked for %s, will retry)",
					pod.Namespace, pod.Name, blockedAge)
			}
			return
		}
		if apierrors.IsNotFound(err) {
			// Pod disappeared since LIST: mark availability stale and keep
			// c.disrupted consumed.
			c.availabilityStale = true
			r.tracker.clear(pod.UID)
			return
		}
		if apierrors.IsConflict(err) {
			// Precondition failed (pod replaced or mutated since LIST): mark
			// availability stale and keep c.disrupted consumed.
			c.availabilityStale = true
			c.result.Transient++
			glog.V(2).Infof("fallback %s precondition conflict for pod=%s/%s: %v",
				string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, err)
			return
		}
		glog.Errorf("fallback %s failed for pod=%s/%s: %v",
			string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, err)
		c.result.Errors++
		return
	}
	glog.Infof("fallback-%s pod=%s/%s (not resized for %s)",
		string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, age)
	c.result.Evicted++
	c.evicted++
	r.tracker.clear(pod.UID)
}

// executePendingRollout runs a deferred workload-wide template fallback for a
// self-healing target after all pods in the cycle have been evaluated.
func (c *resizeCycle) executePendingRollout(ctx context.Context) {
	r := c.resizer
	if ctx.Err() != nil {
		glog.V(2).Infof("deferring workload rollout: resize cycle was truncated (%v)", ctx.Err())
		return
	}
	if c.hasProtectedConflict {
		for _, pr := range c.pendingRollout {
			if r.tracker.firstWarning(pr.pod.UID, "fallback-skip") {
				logWarningf("pod=%s/%s not resized for %s, but skipping workload rollout: another pod is yielded to an external resizer or admission webhook",
					pr.pod.Namespace, pr.pod.Name, pr.age)
			}
		}
		return
	}
	if c.snap.NodeBound && c.someDoNotFit {
		const reason = "a rollout would also replace pods the kubelet reported as not fitting their node"
		for _, pr := range c.pendingRollout {
			c.result.FallbackSkippedNodeBound++
			if r.tracker.firstWarning(pr.pod.UID, "fallback-skip") {
				logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
					pr.pod.Namespace, pr.pod.Name, pr.age, reason, formatResourceRequests(c.desired))
			}
		}
		return
	}
	if !c.canDisrupt(nil, disruptionRollout) {
		return
	}
	if c.snap.NodeBound {
		if reason := c.checkDaemonSetFleetFit(ctx); reason != "" {
			for _, pr := range c.pendingRollout {
				c.result.FallbackSkippedNodeBound++
				if r.tracker.firstWarning(pr.pod.UID, "fallback-skip") {
					logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
						pr.pod.Namespace, pr.pod.Name, pr.age, reason, formatResourceRequests(c.desired))
				}
			}
			return
		}
	}

	// Reserve disruption capacity before calling ensureTemplate so an
	// ambiguous template PATCH failure keeps the slot consumed.
	c.disrupted++
	changed, err := c.ensureTemplate(ctx)
	if err != nil {
		first := c.pendingRollout[0]
		glog.Errorf("fallback: template patch failed, not recreating pod=%s/%s this cycle: %v",
			first.pod.Namespace, first.pod.Name, err)
		c.result.Errors++
		return
	}
	if !changed {
		c.disrupted--
		for _, pr := range c.pendingRollout {
			c.result.RecreateStuck++
			if pr.age > 3*r.fallbackConfig.GracePeriod {
				glog.Errorf("pod=%s/%s still not resized %s after its template was already brought to the desired size; "+
					"the rollout is likely wedged (desired size may be unschedulable) — manual intervention may be needed",
					pr.pod.Namespace, pr.pod.Name, pr.age)
			} else {
				glog.V(2).Infof("pod=%s/%s still not resized %s; template already at desired, awaiting controller rollout",
					pr.pod.Namespace, pr.pod.Name, pr.age)
			}
		}
		return
	}
	for _, pr := range c.pendingRollout {
		glog.Infof("fallback: template updated; controller will recreate pod=%s/%s (not resized for %s)",
			pr.pod.Namespace, pr.pod.Name, pr.age)
		c.result.RecreateTriggered++
		r.tracker.clear(pr.pod.UID)
	}
}

func podPreconditions(pod *v1.Pod) *metav1.Preconditions {
	if pod.UID == "" && pod.ResourceVersion == "" {
		return nil
	}
	p := &metav1.Preconditions{}
	if pod.UID != "" {
		uid := pod.UID
		p.UID = &uid
	}
	if pod.ResourceVersion != "" {
		rv := pod.ResourceVersion
		p.ResourceVersion = &rv
	}
	return p
}

// evictForFallback evicts a pod via the Eviction API so the controller
// recreates it at the new size. The eviction honours PodDisruptionBudgets.
func (r *podResizer) evictForFallback(ctx context.Context, pod *v1.Pod) error {
	if r.dryRun {
		return nil
	}
	eviction := &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
	}
	precond := podPreconditions(pod)
	if pod.Spec.TerminationGracePeriodSeconds != nil || precond != nil {
		eviction.DeleteOptions = &metav1.DeleteOptions{
			GracePeriodSeconds: pod.Spec.TerminationGracePeriodSeconds,
			Preconditions:      precond,
		}
	}
	return r.clientset.CoreV1().Pods(pod.Namespace).EvictV1(ctx, eviction)
}

// deleteForFallback deletes a pod so its controller recreates it at the new size.
func (r *podResizer) deleteForFallback(ctx context.Context, pod *v1.Pod) error {
	if r.dryRun {
		return nil
	}
	grace := int64(30)
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		grace = *pod.Spec.TerminationGracePeriodSeconds
	}
	return r.clientset.CoreV1().Pods(pod.Namespace).Delete(
		ctx, pod.Name,
		metav1.DeleteOptions{
			GracePeriodSeconds: &grace,
			Preconditions:      podPreconditions(pod),
		},
	)
}

// podState holds all cross-cycle tracking state for a single pod UID.
type podState struct {
	notResizedSince      time.Time
	evictionBlockedSince time.Time
	rejection            *rejectionEntry
	conflict             *conflictEntry // kept across clear(): see yieldToOtherManager
	noFit                *noFitEntry
	warned               map[string]bool // warn-once per kind
}

// resizeTracker remembers per-pod cross-cycle state (fallback grace clocks,
// permanent rejections, external conflicts, cached node-fit failures, and
// warn-once markers), keyed by pod UID to survive pod-name reuse on DaemonSets.
type resizeTracker struct {
	mu   sync.Mutex
	pods map[types.UID]*podState
}

func newResizeTracker() *resizeTracker {
	return &resizeTracker{
		pods: make(map[types.UID]*podState),
	}
}

// state returns the podState for uid, allocating it if absent. Caller must hold t.mu.
func (t *resizeTracker) state(uid types.UID) *podState {
	s := t.pods[uid]
	if s == nil {
		s = &podState{}
		t.pods[uid] = s
	}
	return s
}

// markNotResized records (once) when a pod first entered a not-yet-completed resize state and
// returns that timestamp. Repeat calls keep the original time so the grace
// period measures continuous, not most-recent, time-not-resized.
func (t *resizeTracker) markNotResized(uid types.UID, now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(uid)
	if !s.notResizedSince.IsZero() {
		return s.notResizedSince
	}
	s.notResizedSince = now
	return now
}

func (t *resizeTracker) clear(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.pods[uid]
	if s == nil {
		return
	}
	s.notResizedSince = time.Time{}
	s.evictionBlockedSince = time.Time{}
	s.rejection = nil
	delete(s.warned, "fallback-skip") // other warn-once kinds (e.g. unschedulable) outlive a successful patch
}

// rejectionEntry is a recorded rejection plus the desired values
// (resourcesKey) it was determined for.
type rejectionEntry struct {
	reason     resizeRejection
	desiredKey string
}

// noFitEntry remembers that a replacement for a pod did not fit its node.
type noFitEntry struct {
	desiredKey string
	at         time.Time
	detail     string
}

func (t *resizeTracker) setNoFit(uid types.UID, desiredKey string, now time.Time, detail string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state(uid).noFit = &noFitEntry{desiredKey: desiredKey, at: now, detail: detail}
}

// cachedNoFit returns a remembered "does not fit" for the same desired
// values younger than ttl.
func (t *resizeTracker) cachedNoFit(uid types.UID, desiredKey string, now time.Time, ttl time.Duration) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.pods[uid]
	if s == nil || s.noFit == nil || s.noFit.desiredKey != desiredKey || now.Sub(s.noFit.at) >= ttl {
		return "", false
	}
	return s.noFit.detail, true
}

// conflictEntry records that a pod's managed fields were set by another
// manager while cpvpa wanted desiredKey.
type conflictEntry struct {
	manager    string
	desiredKey string
	takingBack bool // desired changed: re-applying once, until a PATCH succeeds
}

// setConflict records a conflict and reports whether it is new for this pod
// or names a different manager (so the caller warns once).
func (t *resizeTracker) setConflict(uid types.UID, manager, desiredKey string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(uid)
	changed := s.conflict == nil || s.conflict.manager != manager
	s.conflict = &conflictEntry{manager: manager, desiredKey: desiredKey}
	return changed
}

func (t *resizeTracker) conflict(uid types.UID) (conflictEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil && s.conflict != nil {
		return *s.conflict, true
	}
	return conflictEntry{}, false
}

// startTakeBack marks a yielded pod as being taken back for desiredKey.
func (t *resizeTracker) startTakeBack(uid types.UID, manager, desiredKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state(uid).conflict = &conflictEntry{manager: manager, desiredKey: desiredKey, takingBack: true}
}

// finishTakeBack drops a take-back entry once its PATCH succeeded. Other
// entries are kept (override mode uses them to warn once).
func (t *resizeTracker) finishTakeBack(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil && s.conflict != nil && s.conflict.takingBack {
		s.conflict = nil
	}
}

func (t *resizeTracker) clearConflict(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil {
		s.conflict = nil
	}
}

// clearClock takes a pod off the fallback clock without touching its other
// state: a pod cpvpa yields to another manager must never be recreated.
func (t *resizeTracker) clearClock(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil {
		s.notResizedSince = time.Time{}
		s.evictionBlockedSince = time.Time{}
	}
}

// keepClock handles a successful re-patch that leaves the resize no easier:
// the fallback clock (notResizedSince) is kept, the rest of the pod's state
// (rejection, eviction-blocked timer) is reset as for a fresh attempt.
func (t *resizeTracker) keepClock(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil {
		s.evictionBlockedSince = time.Time{}
		s.rejection = nil
	}
}

// setRejection records a pod's rejection for the given desired values. It
// returns true when the pod had no rejection, a different reason, or a
// desired-dependent reason under new desired values, so the caller warns
// once per occurrence instead of on every poll.
func (t *resizeTracker) setRejection(uid types.UID, reason resizeRejection, desiredKey string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(uid)
	prev := s.rejection
	s.rejection = &rejectionEntry{reason: reason, desiredKey: desiredKey}
	return prev == nil || prev.reason != reason || (!reason.podStable() && prev.desiredKey != desiredKey)
}

// rejection returns the pod's recorded rejection if it still applies:
// pod-stable reasons always do; desired-dependent ones only while the
// desired values are unchanged. A stale entry is kept (not deleted) so a
// repeat rejection for the same reason does not warn again.
func (t *resizeTracker) rejection(uid types.UID, desiredKey string) (resizeRejection, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.pods[uid]
	if s == nil || s.rejection == nil || (!s.rejection.reason.podStable() && s.rejection.desiredKey != desiredKey) {
		return "", false
	}
	return s.rejection.reason, true
}

// firstWarning reports true the first time it is called for a (pod, kind)
// pair, so a condition is logged once per pod instead of every poll.
func (t *resizeTracker) firstWarning(uid types.UID, kind string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(uid)
	if s.warned[kind] {
		return false
	}
	if s.warned == nil {
		s.warned = make(map[string]bool)
	}
	s.warned[kind] = true
	return true
}

// markEvictionBlocked records the first time a pod's eviction was blocked
// by a PodDisruptionBudget. Returns the timestamp (existing or new).
func (t *resizeTracker) markEvictionBlocked(uid types.UID, now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(uid)
	if !s.evictionBlockedSince.IsZero() {
		return s.evictionBlockedSince
	}
	s.evictionBlockedSince = now
	return now
}

// retain drops tracker entries for UIDs not present in live, so pods that
// disappear while not resized (scaled down, drained, deleted elsewhere) don't
// leak entries across the lifetime of the process.
func (t *resizeTracker) retain(live map[types.UID]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for uid := range t.pods {
		if !live[uid] {
			delete(t.pods, uid)
		}
	}
}

// buildResizePatch produces a strategic-merge patch body that brings the
// pod's containers to `desired`. It returns (nil, false) if nothing needs
// to change, which lets the caller skip the API call entirely.
// The patch is scoped to containers cpvpa actually manages — containers in
// the pod that aren't in `desired` are left alone.
func buildResizePatch(pod *v1.Pod, desired map[string]v1.ResourceRequirements) ([]byte, bool) {
	type containerPatch struct {
		Name      string                  `json:"name"`
		Resources v1.ResourceRequirements `json:"resources"`
	}

	var changed []containerPatch
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		if resourcesSatisfied(c.Resources, want) {
			continue
		}
		changed = append(changed, containerPatch{Name: c.Name, Resources: want})
	}
	if len(changed) == 0 {
		return nil, false
	}

	payload := map[string]any{
		"spec": map[string]any{
			"containers": changed,
		},
	}
	if pod.UID != "" || pod.ResourceVersion != "" {
		meta := map[string]any{}
		if pod.UID != "" {
			meta["uid"] = pod.UID
		}
		if pod.ResourceVersion != "" {
			meta["resourceVersion"] = pod.ResourceVersion
		}
		payload["metadata"] = meta
	}
	body, err := json.Marshal(payload)
	if err != nil {
		// Marshalling a fixed-shape struct can't realistically fail; if it
		// does, log and signal no-op so we don't crash the poll loop.
		glog.Errorf("failed to marshal resize patch: %v", err)
		return nil, false
	}
	return body, true
}

func resourcesSatisfied(a, b v1.ResourceRequirements) bool {
	return resourceListSatisfied(a.Requests, b.Requests) &&
		resourceListSatisfied(a.Limits, b.Limits)
}

func resourceListSatisfied(have, want v1.ResourceList) bool {
	for k, wv := range want {
		hv, ok := have[k]
		if !ok || hv.Cmp(wv) != 0 {
			return false
		}
	}
	return true
}

type resizeStatus int

const (
	resizeStatusOK resizeStatus = iota
	resizeStatusInProgress
	resizeStatusDeferred
	resizeStatusInfeasible
	// resizeStatusRejected is never returned by classifyResize: it marks a
	// pod whose /resize cpvpa skipped (or the API server refused) because it
	// can never succeed as requested. Unlike Infeasible, it carries no
	// node-fit signal.
	resizeStatusRejected
)

func (s resizeStatus) String() string {
	switch s {
	case resizeStatusInProgress:
		return "InProgress"
	case resizeStatusDeferred:
		return "Deferred"
	case resizeStatusInfeasible:
		return "Infeasible"
	case resizeStatusRejected:
		return "Rejected"
	default:
		return "OK"
	}
}

// classifyResize inspects the pod conditions added by the kubelet to
// figure out what state the resize is in.
func classifyResize(pod *v1.Pod) resizeStatus {
	// Scan every condition and keep the most severe state, so the result does
	// not depend on the order of pod.Status.Conditions. The two resize
	// conditions are mutually exclusive in normal kubelet behaviour; computing a
	// precedence is defensive against a pod ever carrying conflicting ones.
	worst := resizeStatusOK
	consider := func(s resizeStatus) {
		if s > worst {
			worst = s
		}
	}
	for _, c := range pod.Status.Conditions {
		if c.Status != v1.ConditionTrue {
			continue
		}
		// Ignore stale resize conditions from an earlier pod generation.
		if c.ObservedGeneration > 0 && pod.Generation > 0 && c.ObservedGeneration < pod.Generation {
			continue
		}
		switch c.Type {
		case v1.PodResizePending:
			if c.Reason == v1.PodReasonInfeasible {
				consider(resizeStatusInfeasible)
			} else {
				consider(resizeStatusDeferred)
			}
		case v1.PodResizeInProgress:
			if c.Reason == v1.PodReasonError {
				// An actuation error will not resolve on its own, so treat it
				// like Infeasible: it must accumulate toward the fallback grace
				// period rather than be classified OK.
				consider(resizeStatusInfeasible)
			} else {
				consider(resizeStatusInProgress)
			}
		}
	}
	return worst
}

// actuation describes whether the kubelet has actually enacted the desired
// resources on the running containers.
type actuation int

const (
	actuationConfirmed actuation = iota // status matches desired for all managed, running containers
	actuationMismatch                   // kubelet reported resources and they differ from desired
	actuationUnknown                    // kubelet has not reported (cs.Resources == nil)
	actuationPending                    // a managed container is not running or has no status yet
)

// actuationState inspects containerStatuses[].Resources to verify that the
// kubelet has actuated the desired resize for every managed container present
// in pod.Spec.Containers. Missing status or non-running managed containers
// return actuationPending rather than vacuously confirming convergence.
func actuationState(pod *v1.Pod, desired map[string]v1.ResourceRequirements) actuation {
	statusByName := make(map[string]*v1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		statusByName[cs.Name] = cs
	}

	sawManaged := false
	sawPending := false
	sawUnknown := false
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		want, managed := desired[c.Name]
		if !managed {
			continue
		}
		sawManaged = true
		cs, ok := statusByName[c.Name]
		if !ok || cs.State.Running == nil {
			sawPending = true
			continue
		}
		if cs.Resources == nil {
			sawUnknown = true
			continue
		}
		if !resourcesSatisfied(*cs.Resources, want) {
			return actuationMismatch
		}
	}
	if !sawManaged || sawPending {
		return actuationPending
	}
	if sawUnknown {
		return actuationUnknown
	}
	return actuationConfirmed
}

// ErrResizeUnsupported is returned (wrapped) by EnsureResizeSubresource when
// discovery answered and the cluster definitively cannot do in-place resize
// (server older than 1.33, or no pods/resize subresource). Any other error
// is a failed discovery call, which says nothing about the cluster.
var ErrResizeUnsupported = errors.New("in-place pod resize unsupported")

// resizeDiscoveryBackoff paces startup retries of a failing discovery call:
// 1s, 2s, 4s, 8s between 5 attempts (~15s) before giving up.
var resizeDiscoveryBackoff = wait.Backoff{Duration: time.Second, Factor: 2, Steps: 5}

// EnsureResizeSubresource checks that the cluster supports the pods/resize
// subresource in its 1.33+ (beta) shape. Call at startup when resize mode is
// not Recreate to fail fast with a clear message. A definitive "no" wraps
// ErrResizeUnsupported; other errors are discovery failures.
//
// Note: discovery (the API server advertising the subresource) cannot confirm
// the InPlacePodVerticalScaling feature gate is enabled on every kubelet;
// that is detected per pod at runtime (containerStatuses[].resources). The
// version check rejects 1.32's alpha API, which used the deprecated
// pod.status.resize field instead of the PodResizePending/InProgress
// conditions this controller relies on.
func EnsureResizeSubresource(client kubernetes.Interface) error {
	serverVersion, err := client.Discovery().ServerVersion()
	if err != nil {
		return fmt.Errorf("failed to discover server version: %w", err)
	}
	ver, err := utilversion.ParseGeneric(serverVersion.GitVersion)
	if err != nil {
		return fmt.Errorf("failed to parse server version %q: %w", serverVersion.GitVersion, err)
	}
	if ver.Major() < 1 || (ver.Major() == 1 && ver.Minor() < 33) {
		return fmt.Errorf("%w: requires Kubernetes 1.33+ (server is %s); "+
			"the 1.32 alpha resize API lacks the PodResizePending/InProgress conditions this controller relies on",
			ErrResizeUnsupported, serverVersion.GitVersion)
	}
	resources, err := client.Discovery().ServerResourcesForGroupVersion("v1")
	if err != nil {
		return fmt.Errorf("failed to discover v1 API resources: %w", err)
	}
	for _, r := range resources.APIResources {
		if r.Name == "pods/resize" {
			return nil
		}
	}
	return fmt.Errorf("%w: cluster does not serve the pods/resize subresource; "+
		"in-place pod resize requires Kubernetes 1.33+ with InPlacePodVerticalScaling enabled (server is %s)",
		ErrResizeUnsupported, serverVersion.GitVersion)
}

// ensureResizeWithRetry runs EnsureResizeSubresource, retrying discovery
// failures with backoff. A definitive ErrResizeUnsupported answer is
// returned immediately.
func ensureResizeWithRetry(client kubernetes.Interface, backoff wait.Backoff) error {
	var lastErr error
	err := wait.ExponentialBackoff(backoff, func() (bool, error) {
		lastErr = EnsureResizeSubresource(client)
		if lastErr == nil {
			return true, nil
		}
		if errors.Is(lastErr, ErrResizeUnsupported) {
			return false, lastErr
		}
		glog.Warningf("in-place resize support check failed, retrying: %v", lastErr)
		return false, nil
	})
	if wait.Interrupted(err) {
		return fmt.Errorf("in-place resize support check kept failing: %w", lastErr)
	}
	return err
}

// resolveResizeMode decides the effective resize mode at startup. InPlace
// requires in-place support and fails otherwise. InPlaceOrRecreate degrades
// to Recreate only when the cluster definitively lacks support; a discovery
// call that keeps failing is returned as an error (the process exits and
// restarts) rather than locking the run into Recreate on a transient blip.
func resolveResizeMode(client kubernetes.Interface, mode ResizeMode, backoff wait.Backoff) (ResizeMode, error) {
	if mode == ResizeModeRecreate {
		return mode, nil
	}
	err := ensureResizeWithRetry(client, backoff)
	switch {
	case err == nil:
		return mode, nil
	case mode == ResizeModeInPlaceOrRecreate && errors.Is(err, ErrResizeUnsupported):
		glog.Warningf("pods/resize unavailable (%v); %s degrading to %s", err, mode, ResizeModeRecreate)
		return ResizeModeRecreate, nil
	case mode == ResizeModeInPlace:
		return mode, fmt.Errorf("in-place resize requires the pods/resize subresource: %w", err)
	default:
		return mode, err
	}
}
