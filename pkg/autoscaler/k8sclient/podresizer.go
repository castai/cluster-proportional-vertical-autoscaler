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

type resizeTarget interface {
	IsSelfHealing(ctx context.Context) (bool, error)
	PatchTemplate(ctx context.Context, resources map[string]v1.ResourceRequirements) (changed bool, err error)
	GetOwnedPods(ctx context.Context) ([]v1.Pod, error)
	// NodeBound reports whether the target's pods are pinned to their node
	// (DaemonSet semantics): a recreated pod asks the SAME node for the same
	// resources, so recreation cannot fix a pod that does not fit.
	NodeBound() bool
	// RecreatesAtNewSize reports whether a pod deleted by the fallback is
	// recreated from the current template (false for a paused Deployment or
	// a partitioned StatefulSet).
	RecreatesAtNewSize(ctx context.Context) (bool, error)
	// DesiredReplicas returns the target's desired replica count (0 when
	// unknown or for DaemonSets).
	DesiredReplicas(ctx context.Context) (int32, error)
	// ValidateManagedContainers checks that every container configured in
	// desired exists in the target's pod template.
	ValidateManagedContainers(ctx context.Context, desired map[string]v1.ResourceRequirements) error
	// PodRecreatesAtDesired reports whether directly evicting pod will
	// recreate it at desired without a workload-wide template rollout.
	PodRecreatesAtDesired(ctx context.Context, pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool
	// TemplatePodSpec returns the workload's current pod template spec (nil if
	// unavailable, e.g. in unit test fakes).
	TemplatePodSpec(ctx context.Context) (*v1.PodSpec, error)
	// OrderedReady reports whether the target is an OnDelete StatefulSet with
	// OrderedReady pod management, where an unready ordinal blocks later ones.
	OrderedReady() bool
}

// targetTraits are the per-target facts the fallback needs.
type targetTraits struct {
	nodeBound    bool // pods are recreated on the same node
	recreatesNew bool // a deleted pod comes back from the current template
	// someDoNotFit: a node-bound target has a pod the kubelet reported as
	// Deferred/Infeasible. A rollout would replace that pod too, with a
	// replacement that can't fit its node, so it must not be triggered.
	someDoNotFit bool
	// hasProtectedConflict: at least one owned pod is yielded to another
	// manager or admission webhook, so a workload-wide rollout must not
	// replace it.
	hasProtectedConflict bool
	// effectiveReplicas is the desired replica count used for pacing
	// disruptive actions (RestartContainer resizes and targeted evictions).
	effectiveReplicas int32
	// orderedReady is true for OnDelete StatefulSets with OrderedReady policy.
	orderedReady bool
	// templatePodSpec is the current workload pod template spec for DaemonSet
	// replacement fit checks.
	templatePodSpec *v1.PodSpec
}

type pendingRollout struct {
	pod *v1.Pod
	age time.Duration
}

// cycleState holds mutable per-cycle budgets and caches shared across pods.
type cycleState struct {
	evicted        int              // completed evictions/deletes this cycle (vs MaxPodsPerCycle)
	disrupted      int              // disruptive operations attempted this cycle (restart /resize, eviction/delete, rollout)
	pendingRollout []pendingRollout // self-healing pods awaiting deferred workload-wide template rollout
	fleetChecked   bool             // whether RollingUpdate DaemonSet fleet fit was already assessed this cycle
	fleetReason    string           // non-empty if the fleet fit check failed or found an unfit node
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
	var result resizeResult

	if err := target.ValidateManagedContainers(ctx, desired); err != nil {
		return result, err
	}

	pods, err := target.GetOwnedPods(ctx)
	if err != nil {
		return result, fmt.Errorf("get owned pods: %w", err)
	}

	result.TargetPods = len(pods)
	cycle := &cycleState{}
	now := r.clock.Now()

	// Exclude terminal pods (Failed/Succeeded, e.g. retained Evicted pods)
	// from replica counts and sibling availability checks: a terminal pod can
	// never become Ready and must not block resizing or evicting live pods.
	// Non-terminal terminating pods (DeletionTimestamp != nil) are kept so
	// ongoing terminations still count against availability.
	activePods := make([]v1.Pod, 0, len(pods))
	for i := range pods {
		if pods[i].Status.Phase == v1.PodFailed || pods[i].Status.Phase == v1.PodSucceeded {
			continue
		}
		activePods = append(activePods, pods[i])
	}

	selfHealing := false
	if r.resizeMode == ResizeModeInPlaceOrRecreate {
		selfHealing, err = target.IsSelfHealing(ctx)
		if err != nil {
			return result, fmt.Errorf("self-heal check: %w", err)
		}
	}
	desiredReplicas, err := target.DesiredReplicas(ctx)
	if err != nil {
		return result, fmt.Errorf("desired replicas check: %w", err)
	}
	effectiveReplicas := desiredReplicas
	if int32(len(activePods)) > effectiveReplicas {
		effectiveReplicas = int32(len(activePods))
	}
	desiredKey := resourcesKey(desired)

	traits := targetTraits{
		nodeBound:         target.NodeBound(),
		recreatesNew:      true,
		effectiveReplicas: effectiveReplicas,
		orderedReady:      target.OrderedReady(),
	}
	if r.resizeMode == ResizeModeInPlaceOrRecreate {
		traits.recreatesNew, err = target.RecreatesAtNewSize(ctx)
		if err != nil {
			return result, fmt.Errorf("recreate check: %w", err)
		}
		if traits.nodeBound {
			tmplSpec, err := target.TemplatePodSpec(ctx)
			if err != nil {
				return result, fmt.Errorf("template pod spec: %w", err)
			}
			traits.templatePodSpec = tmplSpec
			for i := range activePods {
				if st := classifyResize(&activePods[i]); (st == resizeStatusDeferred || st == resizeStatusInfeasible) && !hasActuationError(&activePods[i]) {
					traits.someDoNotFit = true
					break
				}
			}
		}
		if selfHealing {
			for i := range activePods {
				if r.hasProtectedConflict(&activePods[i], desired, desiredKey) {
					traits.hasProtectedConflict = true
					break
				}
			}
		}
	}

	templatePatched := false
	ensureTemplate := func() (bool, error) {
		if templatePatched {
			return true, nil // already changed earlier this cycle
		}
		changed, err := target.PatchTemplate(ctx, desired)
		if err != nil {
			return false, err
		}
		if changed {
			templatePatched = true
		}
		return changed, nil
	}

	live := make(map[types.UID]bool, len(activePods))
	for i := range activePods {
		live[activePods[i].UID] = true
	}
	defer r.tracker.retain(live)

	for i := range activePods {
		pod := &activePods[i]

		if err := ctx.Err(); err != nil {
			glog.Warningf("resize cycle truncated after %d/%d pods: %v", i, len(activePods), err)
			break
		}

		if (pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) || pod.DeletionTimestamp != nil {
			continue
		}

		// A scheduled pod whose containers have never started is picked up on
		// a later poll: its node's resize support can't be told yet, and the
		// container will start from the latest spec anyway. Unscheduled pods
		// are patched (the scheduler uses the new values), and so are pods
		// whose containers ran before but are not running now (crash loop):
		// the API server accepts that resize, and the kubelet applies it on
		// the next restart — often exactly the fix an OOM-looping pod needs.
		if pod.Spec.NodeName != "" && !hasRunningContainer(pod) && !hasStartedBefore(pod) {
			result.WaitingToStart++
			continue
		}

		// Skip an older-revision pod that does not have any container managed
		// by cpvpa (e.g. mid-rollout after a container rename): never count it
		// as AlreadyOK or disrupt it.
		if !hasManagedContainer(pod, desired) {
			continue
		}

		patchBody, needsPatch := buildResizePatch(pod, desired)
		// A pod the scheduler can't place (e.g. a replacement after a
		// fallback recreation) has nothing running to confirm, so it would
		// otherwise count as AlreadyOK. Surface it; still patch it if it
		// needs a resize, since a smaller size may let it schedule.
		if msg, unschedulable := unschedulableReason(pod); unschedulable {
			result.Unschedulable++
			if r.tracker.firstWarning(pod.UID, "unschedulable") {
				logWarningf("pod=%s/%s can't be scheduled: %s", pod.Namespace, pod.Name, msg)
			}
			if !needsPatch {
				continue
			}
		}
		if !needsPatch {
			act := actuationState(pod, desired)
			status := classifyResize(pod)
			if act == actuationConfirmed {
				// All managed containers are running and actuated at desired.
				// Any pod-wide PodResizePending/PodResizeInProgress condition
				// belongs to an unmanaged container (e.g. a sidecar) and must
				// not trigger fallback.
				result.AlreadyOK++
				r.tracker.clear(pod.UID)
			} else if status != resizeStatusOK {
				r.accountNotResized(ctx, target, activePods, pod, status, now, selfHealing, desired, traits, ensureTemplate, cycle, &result)
			} else {
				switch act {
				case actuationMismatch:
					result.ActuationLag++
					firstSeen := r.tracker.markNotResized(pod.UID, now)
					age := now.Sub(firstSeen)
					glog.V(2).Infof("pod=%s/%s actuation mismatch (not resized for %s)", pod.Namespace, pod.Name, age)
					r.maybeFallbackEvict(ctx, target, activePods, pod, now, age, selfHealing, resizeStatusOK, desired, traits, ensureTemplate, cycle, &result)
				case actuationUnknown:
					// A running container with nil status.resources: the node's
					// kubelet has no in-place support, so it cannot confirm
					// actuation. But the spec already matches desired, and such a
					// kubelet runs containers from the spec, so there is nothing
					// to do. It must NOT be treated as stuck: the fallback would
					// recreate a correctly sized pod, and its replacement (same
					// size, same kind of node) again, every grace period.
					result.ActuationUnknown++
					r.tracker.clear(pod.UID)
				case actuationPending:
					// A managed container is not currently running (Waiting /
					// Terminated / status absent): do not vacuously confirm
					// convergence or clear unresolved mismatch history.
					result.WaitingToStart++
				}
			}
			continue
		}

		// Another resizer (or a webhook) set the fields cpvpa wants to change.
		// Checked before rejections: a yielded pod must never reach the
		// recreation fallback, which would evict it over someone else's sizing.
		if r.yieldToOtherManager(pod, desired, desiredKey, &result) {
			continue
		}

		// Only a pod that still needs a resize can have it rejected; checking
		// before buildResizePatch would mark correctly sized pods as stuck.
		// A pod whose resize is permanently rejected (determined this poll or
		// on an earlier one) is skipped; the fallback machinery still sees it
		// so InPlaceOrRecreate can converge it via recreation, which does not
		// depend on in-place support.
		if reason, rejected := r.tracker.rejection(pod.UID, desiredKey); rejected {
			r.noteRejection(ctx, target, activePods, pod, reason, "", now, selfHealing, desired, traits, ensureTemplate, cycle, &result)
			continue
		}
		if reason, rejected := precheckResize(pod, desired); rejected {
			r.noteRejection(ctx, target, activePods, pod, reason, "", now, selfHealing, desired, traits, ensureTemplate, cycle, &result)
			continue
		}

		// Pace resizes that require a container restart (resizePolicy:
		// RestartContainer) across multi-replica workloads so all replicas
		// are never restarted simultaneously (pods/resize does not check PDBs).
		// Unscheduled pods (NodeName == "") have no running container to
		// interrupt and are exempt so shrinking them can unblock scheduling.
		// When all restart-affected managed containers are already stopped
		// (e.g. CrashLoopBackOff), allow one recovery resize per cycle without
		// requiring healthy siblings so an all-crashing workload can recover.
		restartRequired := pod.Spec.NodeName != "" && needsContainerRestart(pod, desired)
		if restartRequired {
			recoveryResize := affectedManagedContainersStopped(pod, desired)
			allowMissing := traits.orderedReady && !podReady(pod)
			if cycle.disrupted > 0 || (!recoveryResize && traits.effectiveReplicas >= 2 && !canDisruptPodWithOptions(pod, activePods, traits.effectiveReplicas, desired, allowMissing)) {
				glog.V(2).Infof("deferring restart-required /resize for pod=%s/%s until siblings are ready",
					pod.Namespace, pod.Name)
				continue
			}
		}

		if r.dryRun {
			glog.Infof("dry-run: would patch /resize for pod=%s/%s: %s",
				pod.Namespace, pod.Name, string(patchBody))
			continue
		}
		// Reserve the disruption slot before sending a restart-required PATCH:
		// if the response is ambiguous (500, timeout, dropped connection after
		// commit), keep it reserved for this cycle so no sibling is disrupted.
		if restartRequired {
			cycle.disrupted++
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
				result.Transient++
				glog.V(2).Infof("resize patch transient error for pod=%s/%s: %v",
					pod.Namespace, pod.Name, patchErr)
				continue
			}
			if apierrors.IsInvalid(patchErr) {
				// Every Invalid response is a rejection: the same PATCH would
				// fail again, and it says nothing about whether the size fits
				// the node. Unrecognized causes are re-checked when the
				// desired values change, like other desired-dependent ones.
				reason, cause := rejectionReasonFromError(patchErr)
				r.noteRejection(ctx, target, activePods, pod, reason, cause, now, selfHealing, desired, traits, ensureTemplate, cycle, &result)
				continue
			}
			result.Errors++
			glog.Errorf("resize patch error for pod=%s/%s: %v",
				pod.Namespace, pod.Name, patchErr)
			continue
		} else {
			result.Applied++
			r.tracker.finishTakeBack(updated.UID)
			// The API server accepted the PATCH, but an admission webhook can
			// still have changed the values. Re-sending would be mutated the
			// same way every poll; wait for the desired values to change.
			if _, stillDiffers := buildResizePatch(updated, desired); stillDiffers {
				r.tracker.clearClock(updated.UID)
				result.ExternalConflict++
				traits.hasProtectedConflict = true
				if r.tracker.setConflict(updated.UID, admissionManager, desiredKey) {
					logWarningf("pod=%s/%s: the /resize was accepted but its resources were changed on admission (desired %s, got %s); "+
						"not re-sending until the desired resources change",
						updated.Namespace, updated.Name, formatResourceRequests(desired), formatPodRequests(updated, desired))
				}
				continue
			}
			// A successful patch is a fresh resize attempt, so normally the
			// fallback clock restarts. Not when the pod was already reported
			// as not fitting (Deferred/Infeasible) and no value went down:
			// the new size is no easier to fit, and resetting would let a
			// node count flapping across a step boundary postpone the
			// fallback forever.
			if s := classifyResize(pod); (s == resizeStatusDeferred || s == resizeStatusInfeasible) && noneDecreased(pod, desired) {
				r.tracker.keepClock(updated.UID)
			} else {
				r.tracker.clear(updated.UID)
			}
		}

		// Do not trigger fallback on the same cycle as a fresh PATCH: the
		// kubelet has not observed the updated spec yet, so any resize
		// condition or status mismatch on `updated` may belong to the previous
		// generation. Record tracking state and observe kubelet's response on
		// the next poll.
		if act := actuationState(updated, desired); act == actuationConfirmed {
			r.tracker.clear(updated.UID)
		} else if status := classifyResize(updated); status != resizeStatusOK {
			switch status {
			case resizeStatusInProgress:
				result.InProgress++
			case resizeStatusDeferred:
				result.Deferred++
			case resizeStatusInfeasible:
				result.Infeasible++
			}
			r.tracker.markNotResized(updated.UID, now)
		} else if act == actuationMismatch {
			result.ActuationLag++
			r.tracker.markNotResized(updated.UID, now)
		} else if act == actuationUnknown {
			result.ActuationUnknown++
			r.tracker.clear(updated.UID)
		}
	}

	// Execute any deferred workload-wide fallback rollout after inspecting
	// every pod in this cycle (so admission conflicts, incomplete scans,
	// same-cycle disruptions, and previous-cycle unresolved restarts are all
	// accounted for regardless of pod iteration order).
	if len(cycle.pendingRollout) > 0 {
		r.executePendingRollout(ctx, activePods, desired, now, traits, ensureTemplate, cycle, &result)
	}

	return result, nil
}

// accountNotResized records a not-yet-completed resize state for one pod.
func (r *podResizer) accountNotResized(
	ctx context.Context,
	target resizeTarget,
	pods []v1.Pod,
	pod *v1.Pod,
	status resizeStatus,
	now time.Time,
	selfHeals bool,
	desired map[string]v1.ResourceRequirements,
	traits targetTraits,
	ensureTemplate func() (bool, error),
	cycle *cycleState,
	result *resizeResult,
) {
	switch status {
	case resizeStatusInProgress:
		result.InProgress++
	case resizeStatusDeferred:
		result.Deferred++
	case resizeStatusInfeasible:
		result.Infeasible++
	case resizeStatusRejected:
		// counted as Rejected by noteRejection
	}
	firstSeen := r.tracker.markNotResized(pod.UID, now)
	age := now.Sub(firstSeen)
	glog.V(2).Infof("pod=%s/%s resize %s (not resized for %s)", pod.Namespace, pod.Name, status, age)
	r.maybeFallbackEvict(ctx, target, pods, pod, now, age, selfHeals, status, desired, traits, ensureTemplate, cycle, result)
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

// canDisruptPod reports whether disrupting pod (via a RestartContainer resize
// or targeted/direct eviction) preserves sibling availability on a multi-replica
// workload: no pod is terminating, desired replica count is present, and every
// other active replica is Ready with no unresolved restart-required resize.
func canDisruptPod(pod *v1.Pod, pods []v1.Pod, effectiveReplicas int32, desired map[string]v1.ResourceRequirements) bool {
	return canDisruptPodWithOptions(pod, pods, effectiveReplicas, desired, false)
}

// canDisruptPodWithOptions is canDisruptPod with an optional narrow exception
// (allowMissingReplicas) for recovering an already-unready pod on an
// OrderedReady OnDelete StatefulSet, where higher ordinals cannot be created
// until the stuck lower ordinal recovers.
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
func (r *podResizer) noteRejection(
	ctx context.Context,
	target resizeTarget,
	pods []v1.Pod,
	pod *v1.Pod,
	reason resizeRejection,
	cause string, // API server message, when the rejection came from a 422
	now time.Time,
	selfHeals bool,
	desired map[string]v1.ResourceRequirements,
	traits targetTraits,
	ensureTemplate func() (bool, error),
	cycle *cycleState,
	result *resizeResult,
) {
	result.Rejected++
	if reason == rejectNodeUnsupported {
		result.Unsupported++
	}
	if r.tracker.setRejection(pod.UID, reason, resourcesKey(desired)) {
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
	r.accountNotResized(ctx, target, pods, pod, resizeStatusRejected, now, selfHeals, desired, traits, ensureTemplate, cycle, result)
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
func (r *podResizer) checkDaemonSetFleetFit(
	ctx context.Context,
	pods []v1.Pod,
	tmpl *v1.PodSpec,
	desired map[string]v1.ResourceRequirements,
	now time.Time,
	cycle *cycleState,
) string {
	if cycle.fleetChecked {
		return cycle.fleetReason
	}
	cycle.fleetChecked = true
	key := resourcesKey(desired)

	// Fast path: check cached negative fit entries and missing node names
	// before making any API calls.
	ownedUIDs := make(map[types.UID]bool, len(pods))
	for i := range pods {
		p := &pods[i]
		if (p.Status.Phase != v1.PodRunning && p.Status.Phase != v1.PodPending) || p.DeletionTimestamp != nil {
			continue
		}
		if p.Spec.NodeName == "" {
			cycle.fleetReason = fmt.Sprintf("pod %s/%s has no assigned node yet", p.Namespace, p.Name)
			return cycle.fleetReason
		}
		if detail, ok := r.tracker.cachedNoFit(p.UID, key, now, r.fallbackConfig.GracePeriod); ok {
			cycle.fleetReason = detail
			return cycle.fleetReason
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
			cycle.fleetReason = fmt.Sprintf("could not list nodes for fleet fit check: %v", err)
			return cycle.fleetReason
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
			cycle.fleetReason = fmt.Sprintf("could not list pods for fleet fit check: %v", err)
			return cycle.fleetReason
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

	for i := range pods {
		p := &pods[i]
		if !ownedUIDs[p.UID] {
			continue
		}
		node := nodesByName[p.Spec.NodeName]
		if node == nil {
			cycle.fleetReason = fmt.Sprintf("could not find node %q in cluster node list", p.Spec.NodeName)
			return cycle.fleetReason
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
		need := replacementPodRequests(p, tmpl, desired)
		if fits, detail := checkNodeFit(node, used, need); !fits {
			r.tracker.setNoFit(p.UID, key, now, detail)
			cycle.fleetReason = detail
			return cycle.fleetReason
		}
	}
	return ""
}

// replacementPodRequests computes the cpu/memory requests of the replacement
// pod that will be created for pod: it starts from the current workload
// template (merged with cpvpa's desired resources) so new sidecars, updated
// unmanaged containers, init containers, and pod-level requests are accounted
// for, while conservatively preserving any admission-injected containers or
// runtime overhead present only on the live pod.
func replacementPodRequests(pod *v1.Pod, tmpl *v1.PodSpec, desired map[string]v1.ResourceRequirements) v1.ResourceList {
	if tmpl == nil {
		spec := pod.Spec
		spec.InitContainers = defaultContainerRequestsFromLimits(pod.Spec.InitContainers)
		return podRequests(&spec, defaultContainerRequestsFromLimits(mergedContainers(pod, desired)))
	}
	spec := *tmpl
	ctrs := mergedContainerSlice(tmpl.Containers, desired)
	tmplNames := make(map[string]bool, len(ctrs))
	for i := range ctrs {
		tmplNames[ctrs[i].Name] = true
	}
	for i := range pod.Spec.Containers {
		if !tmplNames[pod.Spec.Containers[i].Name] {
			ctrs = append(ctrs, pod.Spec.Containers[i])
		}
	}
	initNames := make(map[string]bool, len(tmpl.InitContainers))
	inits := append([]v1.Container(nil), tmpl.InitContainers...)
	for i := range inits {
		initNames[inits[i].Name] = true
	}
	for i := range pod.Spec.InitContainers {
		if !initNames[pod.Spec.InitContainers[i].Name] {
			inits = append(inits, pod.Spec.InitContainers[i])
		}
	}
	spec.InitContainers = defaultContainerRequestsFromLimits(inits)
	ctrs = defaultContainerRequestsFromLimits(ctrs)
	if len(spec.Overhead) == 0 && len(pod.Spec.Overhead) > 0 {
		spec.Overhead = pod.Spec.Overhead
	}
	return podRequests(&spec, ctrs)
}

// defaultContainerRequestsFromLimits mirrors Kubernetes Pod creation defaulting
// (pkg/apis/core/v1/defaults.go): when a container specifies a cpu or memory
// limit without an explicit request for that resource, Kubernetes defaults the
// request to the limit on the created Pod.
func defaultContainerRequestsFromLimits(containers []v1.Container) []v1.Container {
	out := make([]v1.Container, len(containers))
	for i := range containers {
		c := containers[i]
		if len(c.Resources.Limits) > 0 {
			var reqs v1.ResourceList
			for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
				if _, exists := c.Resources.Requests[name]; exists {
					continue
				}
				if limit, exists := c.Resources.Limits[name]; exists {
					if reqs == nil {
						reqs = make(v1.ResourceList, len(c.Resources.Requests)+2)
						for k, v := range c.Resources.Requests {
							reqs[k] = v.DeepCopy()
						}
					}
					reqs[name] = limit.DeepCopy()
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

// maybeFallbackEvict handles the InPlaceOrRecreate fallback for one not-resized pod.
func (r *podResizer) maybeFallbackEvict(
	ctx context.Context,
	target resizeTarget,
	pods []v1.Pod,
	pod *v1.Pod,
	now time.Time,
	age time.Duration,
	selfHeals bool,
	status resizeStatus,
	desired map[string]v1.ResourceRequirements,
	traits targetTraits,
	ensureTemplate func() (bool, error),
	cycle *cycleState,
	result *resizeResult,
) {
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
	if traits.nodeBound && (status == resizeStatusDeferred ||
		(status == resizeStatusInfeasible && !hasActuationError(pod))) {
		result.FallbackSkippedNodeBound++
		if r.tracker.firstWarning(pod.UID, "fallback-skip") {
			msg := fmt.Sprintf("pod=%s/%s on node-bound target: not recreating %s pod on node %q — "+
				"the replacement would ask the same node for the same resources (desired %s) and stay Pending",
				pod.Namespace, pod.Name, status, pod.Spec.NodeName, formatResourceRequests(desired))
			if node, err := r.clientset.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{}); err == nil {
				msg += fmt.Sprintf("; node allocatable: cpu=%s memory=%s",
					node.Status.Allocatable.Cpu().String(), node.Status.Allocatable.Memory().String())
			}
			glog.Error(msg)
		}
		return
	}
	// A paused Deployment or a partitioned StatefulSet would recreate the
	// pod from the old template (old ReplicaSet / current revision): it
	// would come back at the old size and be disrupted again every grace
	// period. And patching the template would roll pods when the rollout is
	// resumed. Leave it to whoever paused it.
	if !traits.recreatesNew {
		result.FallbackSkippedOldSize++
		if r.tracker.firstWarning(pod.UID, "fallback-skip") {
			logWarningf("pod=%s/%s not resized for %s, but not recreating it: the target is paused or partitioned, "+
				"so its controller would recreate it at the old size (desired %s)",
				pod.Namespace, pod.Name, age, formatResourceRequests(desired))
		}
		return
	}
	// Any other disruption of a node-bound pod (rejection, actuation error or
	// mismatch) is only safe if the replacement fits: it lands on the same
	// node at the desired size. For self-healing node-bound targets
	// (RollingUpdate DaemonSets), fleet fit is checked once after the pod loop
	// in executePendingRollout so it does not starve earlier pods or repeat work.
	if traits.nodeBound && !selfHeals {
		if cycle.evicted >= r.fallbackConfig.MaxPodsPerCycle {
			return // can't disrupt it this cycle anyway; don't spend API calls
		}
		reason := ""
		if fits, detail, err := r.replacementFits(ctx, pod, traits.templatePodSpec, desired, now); err != nil {
			reason = fmt.Sprintf("could not check that the replacement fits node %q: %v", pod.Spec.NodeName, err)
		} else if !fits {
			reason = detail
		}
		if reason != "" {
			result.FallbackSkippedNodeBound++
			if r.tracker.firstWarning(pod.UID, "fallback-skip") {
				logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
					pod.Namespace, pod.Name, age, reason, formatResourceRequests(desired))
			}
			return
		}
	}
	if r.dryRun {
		glog.Infof("dry-run: would fall back (recreate/delete) pod=%s/%s (not resized for %s)",
			pod.Namespace, pod.Name, age)
		return
	}
	// Targeted eviction for a self-healing Deployment whose template and the
	// pod's own ReplicaSet already carry the desired size (e.g. after scaling
	// up in-place and scaling back down to base): a template patch would be a
	// permanent no-op, whereas evicting only this pod recreates it at desired
	// without rolling healthy (or conflict-protected) siblings.
	targetedEvict := selfHeals && !traits.nodeBound && target.PodRecreatesAtDesired(ctx, pod, desired)
	if selfHeals && !targetedEvict {
		// Defer workload-wide template rollout until after all pods in this
		// cycle have been processed (see executePendingRollout).
		cycle.pendingRollout = append(cycle.pendingRollout, pendingRollout{pod: pod, age: age})
		return
	}
	if targetedEvict {
		if traits.effectiveReplicas >= 2 {
			if cycle.disrupted > 0 || !canDisruptPod(pod, pods, traits.effectiveReplicas, desired) {
				glog.V(2).Infof("deferring targeted fallback eviction for pod=%s/%s until siblings are ready",
					pod.Namespace, pod.Name)
				return
			}
		} else if cycle.evicted >= r.fallbackConfig.MaxPodsPerCycle {
			return
		}
	} else if !selfHeals {
		// Respect MaxPodsPerCycle, and do not mix a direct disruption with an
		// earlier RestartContainer resize or ambiguous failed attempt. For
		// multi-replica non-node-bound targets (bare ReplicaSets and OnDelete
		// StatefulSets), also require healthy siblings so consecutive polls
		// cannot evict the last available replica.
		if cycle.evicted >= r.fallbackConfig.MaxPodsPerCycle || cycle.disrupted > cycle.evicted {
			return
		}
		if !traits.nodeBound && traits.effectiveReplicas >= 2 {
			// On an OrderedReady OnDelete StatefulSet, a persistently unready
			// lower ordinal prevents higher ordinals from being created; allow
			// recovering an already-unready pod even when higher ordinals are
			// missing (still requiring no terminating sibling and all existing
			// siblings Ready, plus grace, preconditions, and PDB enforcement).
			allowMissing := traits.orderedReady && !podReady(pod)
			if cycle.disrupted > 0 || !canDisruptPodWithOptions(pod, pods, traits.effectiveReplicas, desired, allowMissing) {
				glog.V(2).Infof("deferring direct fallback eviction for pod=%s/%s until siblings are ready",
					pod.Namespace, pod.Name)
				return
			}
		}
	}
	if !targetedEvict {
		// Non-self-healing targets: ensure the template is updated before
		// disrupting the pod. Reserve the disruption slot before calling
		// ensureTemplate so an ambiguous template failure does not leave
		// disruption budget available to later pods.
		cycle.disrupted++
		_, err := ensureTemplate()
		if err != nil {
			glog.Errorf("fallback: template patch failed, not recreating pod=%s/%s this cycle: %v",
				pod.Namespace, pod.Name, err)
			result.Errors++
			return
		}
		// Template update succeeded for a non-self-healing target (does not
		// roll pods on its own); release before reserving for eviction below.
		cycle.disrupted--
	}

	// Reserve the disruption slot before sending the eviction/delete request;
	// only release it on definitive pre-commit rejections (429/404/409).
	cycle.disrupted++
	var err error
	if r.fallbackConfig.DisruptionMethod == FallbackDisruptionEviction {
		err = r.evictForFallback(ctx, pod)
	} else {
		err = r.deleteForFallback(ctx, pod)
	}
	if err != nil {
		if apierrors.IsTooManyRequests(err) {
			cycle.disrupted--
			// PDB blocked the eviction. Keep the tracker entry, do NOT consume
			// MaxPodsPerCycle budget, and record blocked count.
			result.EvictionBlocked++
			blockedNow := now
			firstBlocked := r.tracker.markEvictionBlocked(pod.UID, blockedNow)
			blockedAge := blockedNow.Sub(firstBlocked)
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
			// Pod disappeared since LIST: keep cycle.disrupted consumed because
			// the cycle's availability snapshot is now stale.
			r.tracker.clear(pod.UID)
			return
		}
		if apierrors.IsConflict(err) {
			// Precondition failed (pod replaced or mutated since LIST): keep
			// cycle.disrupted consumed because the availability snapshot is stale.
			result.Transient++
			glog.V(2).Infof("fallback %s precondition conflict for pod=%s/%s: %v",
				string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, err)
			return
		}
		glog.Errorf("fallback %s failed for pod=%s/%s: %v",
			string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, err)
		result.Errors++
		return
	}
	glog.Infof("fallback-%s pod=%s/%s (not resized for %s)",
		string(r.fallbackConfig.DisruptionMethod), pod.Namespace, pod.Name, age)
	result.Evicted++
	cycle.evicted++
	r.tracker.clear(pod.UID)
}

// executePendingRollout runs a deferred workload-wide template fallback for a
// self-healing target after all pods in the cycle have been evaluated.
func (r *podResizer) executePendingRollout(
	ctx context.Context,
	pods []v1.Pod,
	desired map[string]v1.ResourceRequirements,
	now time.Time,
	traits targetTraits,
	ensureTemplate func() (bool, error),
	cycle *cycleState,
	result *resizeResult,
) {
	if ctx.Err() != nil {
		glog.V(2).Infof("deferring workload rollout: resize cycle was truncated (%v)", ctx.Err())
		return
	}
	if traits.hasProtectedConflict {
		for _, pr := range cycle.pendingRollout {
			if r.tracker.firstWarning(pr.pod.UID, "fallback-skip") {
				logWarningf("pod=%s/%s not resized for %s, but skipping workload rollout: another pod is yielded to an external resizer or admission webhook",
					pr.pod.Namespace, pr.pod.Name, pr.age)
			}
		}
		return
	}
	if cycle.disrupted > 0 {
		glog.V(2).Infof("deferring workload rollout: another disruptive action already ran this cycle")
		return
	}
	// Do not start a workload-wide rollout while a sibling pod still has an
	// unresolved restart-required resize from a previous cycle (e.g. Deferred).
	triggering := make(map[types.UID]bool, len(cycle.pendingRollout))
	for _, pr := range cycle.pendingRollout {
		triggering[pr.pod.UID] = true
	}
	for i := range pods {
		p := &pods[i]
		if (p.Status.Phase != v1.PodRunning && p.Status.Phase != v1.PodPending) || p.DeletionTimestamp != nil {
			continue
		}
		if triggering[p.UID] {
			continue
		}
		if podHasUnresolvedRestart(p, desired) {
			glog.V(2).Infof("deferring workload rollout: sibling pod=%s/%s has an unresolved restart-required resize",
				p.Namespace, p.Name)
			return
		}
	}
	if traits.nodeBound {
		reason := ""
		if traits.someDoNotFit {
			reason = "a rollout would also replace pods the kubelet reported as not fitting their node"
		} else {
			reason = r.checkDaemonSetFleetFit(ctx, pods, traits.templatePodSpec, desired, now, cycle)
		}
		if reason != "" {
			for _, pr := range cycle.pendingRollout {
				result.FallbackSkippedNodeBound++
				if r.tracker.firstWarning(pr.pod.UID, "fallback-skip") {
					logWarningf("pod=%s/%s not resized for %s, but not recreating it on node-bound target: %s (desired %s)",
						pr.pod.Namespace, pr.pod.Name, pr.age, reason, formatResourceRequests(desired))
				}
			}
			return
		}
	}

	// Reserve disruption capacity before calling ensureTemplate so an
	// ambiguous template PATCH failure keeps the slot consumed.
	cycle.disrupted++
	changed, err := ensureTemplate()
	if err != nil {
		first := cycle.pendingRollout[0]
		glog.Errorf("fallback: template patch failed, not recreating pod=%s/%s this cycle: %v",
			first.pod.Namespace, first.pod.Name, err)
		result.Errors++
		return
	}
	if !changed {
		cycle.disrupted--
		for _, pr := range cycle.pendingRollout {
			result.RecreateStuck++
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
	for _, pr := range cycle.pendingRollout {
		glog.Infof("fallback: template updated; controller will recreate pod=%s/%s (not resized for %s)",
			pr.pod.Namespace, pr.pod.Name, pr.age)
		result.RecreateTriggered++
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

// resizeTracker remembers the first time each pod was continuously seen in a
// not-yet-completed resize state (Infeasible, Deferred, or InProgress), so we can apply
// the fallback grace period to any pod that fails to resize in time. It is
// keyed by pod UID to survive pod-name reuse on DaemonSets.
type resizeTracker struct {
	mu                   sync.Mutex
	notResizedSince      map[types.UID]time.Time
	evictionBlockedSince map[types.UID]time.Time
	rejections           map[types.UID]rejectionEntry
	conflicts            map[types.UID]conflictEntry // kept across clear(): see yieldToOtherManager
	noFit                map[types.UID]noFitEntry
	warned               map[types.UID]map[string]bool // warn-once per (pod, kind)
}

func newResizeTracker() *resizeTracker {
	return &resizeTracker{
		notResizedSince:      make(map[types.UID]time.Time),
		evictionBlockedSince: make(map[types.UID]time.Time),
		rejections:           make(map[types.UID]rejectionEntry),
		conflicts:            make(map[types.UID]conflictEntry),
		noFit:                make(map[types.UID]noFitEntry),
		warned:               make(map[types.UID]map[string]bool),
	}
}

// markNotResized records (once) when a pod first entered a not-yet-completed resize state and
// returns that timestamp. Repeat calls keep the original time so the grace
// period measures continuous, not most-recent, time-not-resized.
func (t *resizeTracker) markNotResized(uid types.UID, now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	if first, ok := t.notResizedSince[uid]; ok {
		return first
	}
	t.notResizedSince[uid] = now
	return now
}

func (t *resizeTracker) clear(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.notResizedSince, uid)
	delete(t.evictionBlockedSince, uid)
	delete(t.rejections, uid)
	delete(t.warned[uid], "fallback-skip") // other warn-once kinds (e.g. unschedulable) outlive a successful patch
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
	t.noFit[uid] = noFitEntry{desiredKey: desiredKey, at: now, detail: detail}
}

// cachedNoFit returns a remembered "does not fit" for the same desired
// values younger than ttl.
func (t *resizeTracker) cachedNoFit(uid types.UID, desiredKey string, now time.Time, ttl time.Duration) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.noFit[uid]
	if !ok || e.desiredKey != desiredKey || now.Sub(e.at) >= ttl {
		return "", false
	}
	return e.detail, true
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
	prev, ok := t.conflicts[uid]
	t.conflicts[uid] = conflictEntry{manager: manager, desiredKey: desiredKey}
	return !ok || prev.manager != manager
}

func (t *resizeTracker) conflict(uid types.UID) (conflictEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.conflicts[uid]
	return e, ok
}

// startTakeBack marks a yielded pod as being taken back for desiredKey.
func (t *resizeTracker) startTakeBack(uid types.UID, manager, desiredKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.conflicts[uid] = conflictEntry{manager: manager, desiredKey: desiredKey, takingBack: true}
}

// finishTakeBack drops a take-back entry once its PATCH succeeded. Other
// entries are kept (override mode uses them to warn once).
func (t *resizeTracker) finishTakeBack(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conflicts[uid].takingBack {
		delete(t.conflicts, uid)
	}
}

func (t *resizeTracker) clearConflict(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.conflicts, uid)
}

// clearClock takes a pod off the fallback clock without touching its other
// state: a pod cpvpa yields to another manager must never be recreated.
func (t *resizeTracker) clearClock(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.notResizedSince, uid)
	delete(t.evictionBlockedSince, uid)
}

// keepClock handles a successful re-patch that leaves the resize no easier:
// the fallback clock (notResizedSince) is kept, the rest of the pod's state
// (rejection, eviction-blocked timer) is reset as for a fresh attempt.
func (t *resizeTracker) keepClock(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.evictionBlockedSince, uid)
	delete(t.rejections, uid)
}

// setRejection records a pod's rejection for the given desired values. It
// returns true when the pod had no rejection, a different reason, or a
// desired-dependent reason under new desired values, so the caller warns
// once per occurrence instead of on every poll.
func (t *resizeTracker) setRejection(uid types.UID, reason resizeRejection, desiredKey string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.rejections[uid]
	t.rejections[uid] = rejectionEntry{reason: reason, desiredKey: desiredKey}
	return !ok || prev.reason != reason || (!reason.podStable() && prev.desiredKey != desiredKey)
}

// rejection returns the pod's recorded rejection if it still applies:
// pod-stable reasons always do; desired-dependent ones only while the
// desired values are unchanged. A stale entry is kept (not deleted) so a
// repeat rejection for the same reason does not warn again.
func (t *resizeTracker) rejection(uid types.UID, desiredKey string) (resizeRejection, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.rejections[uid]
	if !ok || (!e.reason.podStable() && e.desiredKey != desiredKey) {
		return "", false
	}
	return e.reason, true
}

// firstWarning reports true the first time it is called for a (pod, kind)
// pair, so a condition is logged once per pod instead of every poll.
func (t *resizeTracker) firstWarning(uid types.UID, kind string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.warned[uid][kind] {
		return false
	}
	if t.warned[uid] == nil {
		t.warned[uid] = make(map[string]bool)
	}
	t.warned[uid][kind] = true
	return true
}

// markEvictionBlocked records the first time a pod's eviction was blocked
// by a PodDisruptionBudget. Returns the timestamp (existing or new).
func (t *resizeTracker) markEvictionBlocked(uid types.UID, now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	if first, ok := t.evictionBlockedSince[uid]; ok {
		return first
	}
	t.evictionBlockedSince[uid] = now
	return now
}

// retain drops tracker entries for UIDs not present in live, so pods that
// disappear while not resized (scaled down, drained, deleted elsewhere) don't
// leak entries across the lifetime of the process.
func (t *resizeTracker) retain(live map[types.UID]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for uid := range t.notResizedSince {
		if !live[uid] {
			delete(t.notResizedSince, uid)
		}
	}
	for uid := range t.evictionBlockedSince {
		if !live[uid] {
			delete(t.evictionBlockedSince, uid)
		}
	}
	for uid := range t.rejections {
		if !live[uid] {
			delete(t.rejections, uid)
		}
	}
	for uid := range t.warned {
		if !live[uid] {
			delete(t.warned, uid)
		}
	}
	for uid := range t.conflicts {
		if !live[uid] {
			delete(t.conflicts, uid)
		}
	}
	for uid := range t.noFit {
		if !live[uid] {
			delete(t.noFit, uid)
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
