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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/version"
	clientset "k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func mustQty(t *testing.T, s string) resource.Quantity {
	t.Helper()
	return resource.MustParse(s)
}

func reqs(t *testing.T, cpu, mem string) v1.ResourceRequirements {
	return v1.ResourceRequirements{
		Requests: v1.ResourceList{
			v1.ResourceCPU:    mustQty(t, cpu),
			v1.ResourceMemory: mustQty(t, mem),
		},
	}
}

// cpuReq builds a ResourceRequirements with only a CPU request.
func cpuReq(cpu string) v1.ResourceRequirements {
	return v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu)},
	}
}

// Pod resize condition helpers.
func infeasibleConds() []v1.PodCondition {
	return []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible}}
}
func deferredConds() []v1.PodCondition {
	return []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred}}
}
func inProgressConds() []v1.PodCondition {
	return []v1.PodCondition{{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue}}
}

// stdFallback is the ResizeFallbackConfig used by most tests:
// 5-minute grace, at most 1 pod disrupted per cycle, delete method.
var stdFallback = ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}

// newPodListServer builds a test server that serves pods on GET
// /api/v1/namespaces/test/pods and returns 404 for all other requests.
func newPodListServer(pods []v1.Pod) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods" {
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse(pods))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
}

// resizeRig bundles the per-test client, selector, and tracker that appear at
// the top of almost every resizeRunningPods test.
type resizeRig struct {
	t        *testing.T
	client   clientset.Interface
	selector labels.Selector
	tracker  *resizeTracker
}

func newResizeRig(t *testing.T, server *httptest.Server) *resizeRig {
	t.Helper()
	return &resizeRig{
		t:        t,
		client:   newResizeTestClient(server),
		selector: labels.SelectorFromSet(map[string]string{"app": "test"}),
		tracker:  newResizeTracker(),
	}
}

// Test helpers for inspecting/seeding resizeTracker clocks.
func (t *resizeTracker) getNotResizedSince(uid types.UID) (time.Time, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.pods[uid]; s != nil && !s.notResizedSince.IsZero() {
		return s.notResizedSince, true
	}
	return time.Time{}, false
}

func (t *resizeTracker) setNotResizedSince(uid types.UID, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state(uid).notResizedSince = at
}

func (t *resizeTracker) setEvictionBlockedSince(uid types.UID, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state(uid).evictionBlockedSince = at
}

// pastGrace pre-seeds the tracker so the named pods appear past the 5-minute
// fallback grace period (10 minutes ago).
func (rig *resizeRig) pastGrace(uids ...string) {
	for _, uid := range uids {
		rig.tracker.setNotResizedSince(types.UID(uid), time.Now().Add(-10*time.Minute))
	}
}

// run invokes resizeRunningPods via a fakeResizeTarget and fatals on error.
func (rig *resizeRig) run(desired map[string]v1.ResourceRequirements, mode ResizeMode, fallback ResizeFallbackConfig, selfHeals bool) resizeResult {
	rig.t.Helper()
	result, err := resizeWithFakeTarget(context.Background(), rig.client, "test", rig.selector, desired, mode, fallback, rig.tracker,
		func(ctx context.Context) bool { return selfHeals }, false)
	if err != nil {
		rig.t.Fatalf("unexpected error: %v", err)
	}
	return result
}

// runDry is like run but with dryRun = true.
func (rig *resizeRig) runDry(desired map[string]v1.ResourceRequirements, mode ResizeMode, fallback ResizeFallbackConfig, selfHeals bool) resizeResult {
	rig.t.Helper()
	result, err := resizeWithFakeTarget(context.Background(), rig.client, "test", rig.selector, desired, mode, fallback, rig.tracker,
		func(ctx context.Context) bool { return selfHeals }, true)
	if err != nil {
		rig.t.Fatalf("unexpected error: %v", err)
	}
	return result
}

// ---------------------------------------------------------------------------
// buildResizePatch tests
// ---------------------------------------------------------------------------

// Verifies that buildResizePatch is a no-op when the pod is already at
// the desired state, and that "1000m" vs "1" don't trigger a spurious
// patch — without this, cpvpa would churn on every poll.
func TestBuildResizePatch_NoOpWhenEqual(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{Name: "main", Resources: reqs(t, "1000m", "256Mi")},
			},
		},
	}
	desired := map[string]v1.ResourceRequirements{
		"main": reqs(t, "1", "256Mi"),
	}
	body, need := buildResizePatch(pod, desired)
	if need {
		t.Fatalf("expected no patch needed, got body=%s", string(body))
	}
}

// Verifies that only managed containers appear in the patch, and that the
// patch is a strategic-merge shape (an array keyed by name, not a
// wholesale replacement).
func TestBuildResizePatch_OnlyManagedContainers(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{Name: "main", Resources: reqs(t, "100m", "128Mi")},
				{Name: "sidecar", Resources: reqs(t, "50m", "64Mi")},
			},
		},
	}
	desired := map[string]v1.ResourceRequirements{
		"main": reqs(t, "500m", "256Mi"),
		// sidecar intentionally omitted — cpvpa doesn't manage it.
	}
	body, need := buildResizePatch(pod, desired)
	if !need {
		t.Fatal("expected patch to be needed")
	}
	var parsed struct {
		Spec struct {
			Containers []struct {
				Name      string `json:"name"`
				Resources v1.ResourceRequirements
			} `json:"containers"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(parsed.Spec.Containers) != 1 || parsed.Spec.Containers[0].Name != "main" {
		t.Fatalf("expected exactly [main] in patch, got %+v", parsed.Spec.Containers)
	}
}

// Verifies that a pod with extra resource dimensions (e.g. limits) that
// are NOT in the desired config does NOT trigger a perpetual patch.
// This is the fix for the churn bug: cpvpa should only compare keys it
// actually manages and leave everything else alone.
func TestBuildResizePatch_NoOpWhenPodHasExtraDimensions(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{{
				Name: "main",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU:    mustQty(t, "250m"),
						v1.ResourceMemory: mustQty(t, "128Mi"),
					},
					Limits: v1.ResourceList{
						v1.ResourceCPU:    mustQty(t, "500m"),
						v1.ResourceMemory: mustQty(t, "256Mi"),
					},
				},
			}},
		},
	}
	// Config only sets requests — cpvpa does not manage limits.
	desired := map[string]v1.ResourceRequirements{
		"main": {
			Requests: v1.ResourceList{
				v1.ResourceCPU:    mustQty(t, "250m"),
				v1.ResourceMemory: mustQty(t, "128Mi"),
			},
		},
	}
	body, need := buildResizePatch(pod, desired)
	if need {
		t.Fatalf("expected no patch needed when pod already satisfies managed keys, got body=%s", string(body))
	}
}

// ---------------------------------------------------------------------------
// classifyResize tests
// ---------------------------------------------------------------------------

// Pod condition matrix: makes sure we classify each kubelet-reported
// state correctly. This is the part that decides whether cpvpa retries,
// waits, or falls back to delete.
func TestClassifyResize(t *testing.T) {
	cases := []struct {
		name       string
		conditions []v1.PodCondition
		want       resizeStatus
	}{
		{
			name:       "no conditions = OK",
			conditions: nil,
			want:       resizeStatusOK,
		},
		{
			name: "pending Deferred",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred,
			}},
			want: resizeStatusDeferred,
		},
		{
			name: "pending Infeasible",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible,
			}},
			want: resizeStatusInfeasible,
		},
		{
			name: "pending false",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizePending, Status: v1.ConditionFalse, Reason: v1.PodReasonDeferred,
			}},
			want: resizeStatusOK,
		},
		{
			name: "in progress true",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizeInProgress, Status: v1.ConditionTrue,
			}},
			want: resizeStatusInProgress,
		},
		{
			name: "in progress false (already done)",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizeInProgress, Status: v1.ConditionFalse,
			}},
			want: resizeStatusOK,
		},
		{
			name: "pending wins over in-progress regardless of slice order",
			conditions: []v1.PodCondition{
				{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue},
				{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred},
			},
			want: resizeStatusDeferred,
		},
		{
			name: "pending false does not win over in-progress",
			conditions: []v1.PodCondition{
				{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue},
				{Type: v1.PodResizePending, Status: v1.ConditionFalse, Reason: v1.PodReasonDeferred},
			},
			want: resizeStatusInProgress,
		},
		{
			name: "in-progress with Error reason is treated as Infeasible (stuck)",
			conditions: []v1.PodCondition{{
				Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, Reason: v1.PodReasonError,
			}},
			want: resizeStatusInfeasible,
		},
		{
			name: "Error in-progress outranks Deferred pending (Error first)",
			conditions: []v1.PodCondition{
				{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, Reason: v1.PodReasonError},
				{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred},
			},
			want: resizeStatusInfeasible,
		},
		{
			name: "Error in-progress outranks Deferred pending (Deferred first)",
			conditions: []v1.PodCondition{
				{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred},
				{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, Reason: v1.PodReasonError},
			},
			want: resizeStatusInfeasible,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &v1.Pod{Status: v1.PodStatus{Conditions: tc.conditions}}
			if got := classifyResize(pod); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// resizeTracker tests
// ---------------------------------------------------------------------------

// Tracker contract: the first-seen timestamp is stable across repeat calls
// (so the grace period measures continuous time-not-resized, not the most recent
// blip), and clear() resets it — clear() is called when a pod returns to OK,
// so a pod that recovers and later fails again starts a fresh grace window
// rather than being recreated on stale history.
func TestResizeTracker_FirstSeenIsStable(t *testing.T) {
	tr := newResizeTracker()
	uid := types.UID("abc")
	t0 := time.Now()
	first := tr.markNotResized(uid, t0)
	if !first.Equal(t0) {
		t.Fatalf("first call should return now, got %v", first)
	}
	t1 := t0.Add(2 * time.Minute)
	second := tr.markNotResized(uid, t1)
	if !second.Equal(t0) {
		t.Fatalf("second call should still return original timestamp, got %v", second)
	}
	tr.clear(uid)
	third := tr.markNotResized(uid, t1)
	if !third.Equal(t1) {
		t.Fatalf("after clear, should return new timestamp, got %v", third)
	}
}

// Sanity: ObjectMeta UIDs do change across pod recreations, so the
// tracker keyed by UID won't falsely carry state across a fallback
// delete + recreate.
func TestResizeTracker_DistinctUIDs(t *testing.T) {
	tr := newResizeTracker()
	t0 := time.Now()
	tr.markNotResized(types.UID("pod-v1"), t0)
	tr.clear(types.UID("pod-v1")) // fallback deleted it
	got := tr.markNotResized(types.UID("pod-v2"), t0.Add(time.Minute))
	if !got.Equal(t0.Add(time.Minute)) {
		t.Fatalf("new pod UID should get fresh timestamp")
	}
}

// retain drops tracker entries for UIDs not present in live (e.g.
// pods deleted by node drain or scale-down), preventing unbounded growth.
func TestResizeTracker_Retain(t *testing.T) {
	tr := newResizeTracker()
	t0 := time.Now()
	tr.markNotResized(types.UID("pod-a"), t0)
	tr.markNotResized(types.UID("pod-b"), t0)

	// Only pod-a is still in the cluster.
	live := map[types.UID]bool{
		types.UID("pod-a"): true,
	}
	tr.retain(live)

	if _, ok := tr.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Fatal("pod-a should still be tracked")
	}
	if _, ok := tr.getNotResizedSince(types.UID("pod-b")); ok {
		t.Fatal("pod-b should have been pruned")
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// fakeResizeTarget implements the resizeTarget interface for testing.
type fakeResizeTarget struct {
	selector  labels.Selector
	namespace string
	selfHeals func(ctx context.Context) bool
	patcher   func(resources map[string]v1.ResourceRequirements) error
	ownsPod   func(pod *v1.Pod) bool
	clientset clientset.Interface
	nodeBound bool
	// recreatesOld simulates a paused Deployment / partitioned StatefulSet.
	recreatesOld bool
	// templateAlreadyCurrent makes PatchTemplate report changed == false,
	// simulating a workload template that already matches desired.
	templateAlreadyCurrent bool
	// replicas sets the desired replica count returned by DesiredReplicas.
	replicas int32
	// podRecreatesAtDesired simulates a Deployment whose template and pod RS
	// already match desired with no rollout in progress (1.1 targeted eviction).
	podRecreatesAtDesired bool
	// validateContainers overrides ValidateManagedContainers if non-nil.
	validateContainers func(desired map[string]v1.ResourceRequirements) error
	// templatePodSpec is returned by TemplatePodSpec for DaemonSet fit tests.
	templatePodSpec *v1.PodSpec
	// orderedReady simulates an OrderedReady OnDelete StatefulSet.
	orderedReady bool
}

func (f *fakeResizeTarget) Observe(ctx context.Context, desired map[string]v1.ResourceRequirements) (*workloadSnapshot, error) {
	if f.validateContainers != nil {
		if err := f.validateContainers(desired); err != nil {
			return nil, err
		}
	}
	pods, err := f.GetOwnedPods(ctx)
	if err != nil {
		return nil, fmt.Errorf("get owned pods: %w", err)
	}
	selfHealing := false
	if f.selfHeals != nil {
		selfHealing = f.selfHeals(ctx)
	}
	return &workloadSnapshot{
		SelfHealing:                   selfHealing,
		RecreatesNew:                  !f.recreatesOld,
		NodeBound:                     f.nodeBound,
		OrderedReady:                  f.orderedReady,
		Replicas:                      f.replicas,
		TemplatePodSpec:               f.templatePodSpec,
		Pods:                          pods,
		podRecreatesAtDesiredOverride: f.podRecreatesAtDesired,
	}, nil
}

func (f *fakeResizeTarget) GetOwnedPods(ctx context.Context) ([]v1.Pod, error) {
	if f.clientset == nil {
		return nil, nil
	}
	list, err := f.clientset.CoreV1().Pods(f.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: f.selector.String(),
	})
	if err != nil {
		return nil, err
	}
	var owned []v1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		if f.ownsPod != nil && !f.ownsPod(pod) {
			continue
		}
		owned = append(owned, *pod)
	}
	return owned, nil
}

func (f *fakeResizeTarget) PatchTemplate(ctx context.Context, resources map[string]v1.ResourceRequirements) (bool, *v1.PodSpec, error) {
	if f.patcher != nil {
		if err := f.patcher(resources); err != nil {
			return false, nil, err
		}
	}
	// templateAlreadyCurrent simulates a template that already matches desired,
	// so the patch is a no-op (changed == false).
	return !f.templateAlreadyCurrent, f.templatePodSpec, nil
}

// makePod builds a pod with the given phase and resize conditions.
func makePod(name string, phase v1.PodPhase, conditions []v1.PodCondition, ctrRes v1.ResourceRequirements) v1.Pod {
	return v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "test",
			Name:              name,
			UID:               types.UID(name),
			DeletionTimestamp: nil,
			Labels:            map[string]string{"app": "test"},
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{{
				Name:      "main",
				Resources: ctrRes,
			}},
		},
		Status: v1.PodStatus{
			Phase:      phase,
			Conditions: conditions,
		},
	}
}

// podListResponse returns a PodList JSON response.
func podListResponse(pods []v1.Pod) []byte {
	pl := v1.PodList{Items: pods}
	b, _ := json.Marshal(pl)
	return b
}

// podResponse returns a single Pod JSON response.
func podResponse(pod *v1.Pod) []byte {
	b, _ := json.Marshal(pod)
	return b
}

// newResizeTestClient creates a clientset.Interface wired to the given test server.
func newResizeTestClient(server *httptest.Server) clientset.Interface {
	return clientset.NewForConfigOrDie(&restclient.Config{
		Host: server.URL,
		ContentConfig: restclient.ContentConfig{
			GroupVersion: &schema.GroupVersion{Group: "", Version: "v1"},
		},
	})
}

func resizeWithFakeTarget(
	ctx context.Context,
	client clientset.Interface,
	namespace string,
	selector labels.Selector,
	desired map[string]v1.ResourceRequirements,
	mode ResizeMode,
	fallback ResizeFallbackConfig,
	tracker *resizeTracker,
	selfHeals func(ctx context.Context) bool,
	dryRun bool,
) (resizeResult, error) {
	fake := &fakeResizeTarget{
		selector:  selector,
		namespace: namespace,
		selfHeals: selfHeals,
		clientset: client,
		patcher:   func(resources map[string]v1.ResourceRequirements) error { return nil },
	}
	r := &podResizer{
		resizeMode:     mode,
		fallbackConfig: fallback,
		dryRun:         dryRun,
		clock:          clock.RealClock{},
		clientset:      client,
		tracker:        tracker,
	}
	return r.resizeRunningPods(ctx, fake, desired)
}

// ---------------------------------------------------------------------------
// resize_runningpods_test.go: podResizer tests
// ---------------------------------------------------------------------------

// TestResizeRunningPods_SkipsNotOwnedPod verifies that a pod matching the
// selector but not owned by the target is neither resized nor disrupted.
func TestResizeRunningPods_SkipsNotOwnedPod(t *testing.T) {
	oldRes := cpuReq("100m")
	newRes := cpuReq("200m")

	foreign := makePod("foreign", v1.PodRunning, nil, oldRes) // would need a patch if considered

	patchCount, disruptCount := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{foreign}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			patchCount++
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&foreign))
		case req.Method == "DELETE" || (req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction")):
			disruptCount++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	fallback := ResizeFallbackConfig{GracePeriod: time.Millisecond, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(ctx context.Context) bool { return false },
		patcher:   func(map[string]v1.ResourceRequirements) error { return nil },
		ownsPod:   func(pod *v1.Pod) bool { return false }, // target owns nothing
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: fallback,
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}

	result, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newRes})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if patchCount != 0 || disruptCount != 0 {
		t.Errorf("foreign pod was touched: patches=%d disruptions=%d, want 0/0", patchCount, disruptCount)
	}
	if result.Applied != 0 || result.Evicted != 0 {
		t.Errorf("Applied=%d Evicted=%d, want 0/0", result.Applied, result.Evicted)
	}
}

// TestResizeRunningPods_RepatchResetsGraceClock guards against premature
// eviction when a pod that was already being tracked (e.g. stuck reaching a
// previous desired size) is re-patched to a new desired size after a cluster
// resize. The successful patch must reset the fallback clock so the new resize
// attempt gets a full grace period; the post-patch actuation mismatch (kubelet
// has not actuated yet) must NOT be measured against the stale timestamp.
func TestResizeRunningPods_RepatchResetsGraceClock(t *testing.T) {
	oldRes := v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m")}}
	newRes := v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("200m")}}

	// Pod spec is still at the old size (so needsPatch is true for newRes), and
	// the kubelet has not yet actuated (status still reports old size).
	runningOldStatus := []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: &oldRes,
	}}
	listed := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "pod-a", UID: types.UID("pod-a"), Labels: map[string]string{"app": "test"}},
		Spec:       v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: oldRes}}},
		Status:     v1.PodStatus{Phase: v1.PodRunning, ContainerStatuses: runningOldStatus},
	}
	// The object returned by the /resize patch: spec now at newRes, but status
	// still at oldRes (actuation pending) -> post-patch actuationMismatch.
	patched := listed
	patched.Spec = v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: newRes}}}

	deleteCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{listed}))
		case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/resize":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&patched))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleteCount++
			w.WriteHeader(http.StatusOK)
		case req.Method == "POST" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/eviction":
			deleteCount++ // count eviction as a disruption too
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	rig := newResizeRig(t, server)
	// Stale entry from the previous (now superseded) desired size: well past grace.
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1", result.Applied)
	}
	if deleteCount != 0 {
		t.Errorf("pod was disrupted %d time(s); want 0 — the fresh patch should reset the grace clock", deleteCount)
	}
	if _, tracked := rig.tracker.getNotResizedSince(types.UID("pod-a")); !tracked {
		t.Errorf("expected a fresh tracker entry started at patch time, found none")
	}
}

// TestResizeRunningPods_AllAlreadyOK verifies that when every pod already
// matches the desired resources we get AlreadyOK == pod count.
func TestResizeRunningPods_AllAlreadyOK(t *testing.T) {
	res := reqs(t, "100m", "128Mi")
	podA := makePod("pod-a", v1.PodRunning, nil, res)
	podA.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &res)}
	podB := makePod("pod-b", v1.PodRunning, nil, res)
	podB.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &res)}
	pods := []v1.Pod{podA, podB}
	server := newPodListServer(pods)
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.TargetPods != 2 {
		t.Errorf("TargetPods = %d, want 2", result.TargetPods)
	}
	if result.AlreadyOK != 2 {
		t.Errorf("AlreadyOK = %d, want 2", result.AlreadyOK)
	}
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0", result.Applied)
	}
}

// TestResizeRunningPods_InProgress verifies that a pod already at desired
// spec but showing InProgress is counted correctly via the no-patch path.
func TestResizeRunningPods_InProgress(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, inProgressConds(), res)

	server := newPodListServer([]v1.Pod{pod})
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0 (no patch needed)", result.Applied)
	}
	if result.InProgress != 1 {
		t.Errorf("InProgress = %d, want 1", result.InProgress)
	}
}

// TestResizeRunningPods_Deferred verifies Deferred counting via the no-patch path.
func TestResizeRunningPods_Deferred(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, deferredConds(), res)

	server := newPodListServer([]v1.Pod{pod})
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0 (no patch needed)", result.Applied)
	}
	if result.Deferred != 1 {
		t.Errorf("Deferred = %d, want 1", result.Deferred)
	}
}

// TestResizeRunningPods_InfeasibleTracksGrace verifies that an Infeasible
// pod is tracked and NOT deleted before the grace period expires.
func TestResizeRunningPods_InfeasibleTracksGrace(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")

	pod := makePod("pod-a", v1.PodRunning, nil, oldRes)

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			p := pod
			p.Spec.Containers = append([]v1.Container(nil), pod.Spec.Containers...)
			p.Spec.Containers[0].Resources = newRes
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(podResponse(&p))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}

	// Phase 1: patch sent; no conditions yet → Applied=1, no delete.
	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1", result.Applied)
	}
	if deleted {
		t.Error("pod was deleted before grace period expired")
	}

	// Phase 2: kubelet wrote Infeasible; spec already matches desired.
	// Pre-seed tracker so grace has elapsed.
	pod.Spec.Containers = append([]v1.Container(nil), pod.Spec.Containers...)
	pod.Spec.Containers[0].Resources = newRes
	pod.Status.Conditions = infeasibleConds()
	rig.pastGrace("pod-a")

	deleted = false
	result = rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Infeasible != 1 {
		t.Errorf("Infeasible = %d, want 1", result.Infeasible)
	}
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1", result.Evicted)
	}
	if !deleted {
		t.Error("pod was NOT deleted after grace period expired")
	}
}

// TestResizeRunningPods_SkipTerminalAndDeleting verifies pods in terminal
// phases or with a DeletionTimestamp are ignored.
func TestResizeRunningPods_SkipTerminalAndDeleting(t *testing.T) {
	res := cpuReq("50m")
	newRes := cpuReq("100m")

	now := metav1.Now()
	pods := []v1.Pod{
		makePod("pod-running", v1.PodRunning, nil, res),
		makePod("pod-succeeded", v1.PodSucceeded, nil, res),
		makePod("pod-failed", v1.PodFailed, nil, res),
		func() v1.Pod {
			p := makePod("pod-deleting", v1.PodRunning, nil, res)
			p.DeletionTimestamp = &now
			return p
		}(),
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse(pods))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			var p v1.Pod
			for i := range pods {
				if pods[i].Name == "pod-running" {
					p = pods[i]
					p.Spec.Containers = append([]v1.Container(nil), pods[i].Spec.Containers...)
					p.Spec.Containers[0].Resources = newRes
					break
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(podResponse(&p))
		case req.Method == "GET" && strings.HasPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"):
			var p v1.Pod
			for i := range pods {
				if pods[i].Name == "pod-running" {
					p = pods[i]
					p.Spec.Containers = append([]v1.Container(nil), pods[i].Spec.Containers...)
					p.Spec.Containers[0].Resources = newRes
					break
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(podResponse(&p))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.TargetPods != 4 {
		t.Errorf("TargetPods = %d, want 4", result.TargetPods)
	}
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1 (only running pod)", result.Applied)
	}
}

// TestResizeRunningPods_Transient404 verifies that a 404 during patch is
// treated as transient (not counted as an error).
func TestResizeRunningPods_Transient404(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, nil, oldRes)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Transient != 1 {
		t.Errorf("Transient = %d, want 1", result.Transient)
	}
	if result.Errors != 0 {
		t.Errorf("Errors = %d, want 0", result.Errors)
	}
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0", result.Applied)
	}
}

// TestResizeRunningPods_MaxPodsPerCycle verifies that MaxPodsPerCycle
// limits fallback deletes in a single cycle.
func TestResizeRunningPods_MaxPodsPerCycle(t *testing.T) {
	res := cpuReq("100m")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	// Pods already have desired spec but are Infeasible so the no-patch
	// path classifies them and the fallback can fire.
	podA := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), res)
	podB := makePod("pod-b", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), res)

	deleteCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA, podB}))
		case req.Method == "DELETE" && strings.HasPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"):
			deleteCount++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a", "pod-b")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1", result.Evicted)
	}
	if deleteCount != 1 {
		t.Errorf("deleteCount = %d, want 1", deleteCount)
	}
}

// TestResizeRunningPods_NoPatchButInfeasible verifies the bug-fix where
// pods whose spec already matches desired but are Infeasible from a
// previous cycle are still tracked and can be fallback-deleted.
func TestResizeRunningPods_NoPatchButInfeasible(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if result.Infeasible != 1 {
		t.Errorf("Infeasible = %d, want 1", result.Infeasible)
	}
	if result.AlreadyOK != 0 {
		t.Errorf("AlreadyOK = %d, want 0 (pod is Infeasible, not OK)", result.AlreadyOK)
	}
	if !deleted {
		t.Error("pod was NOT deleted after grace period expired")
	}
}

// TestResizeRunningPods_PendingPodIncluded verifies that Pending pods are
// included for convergence.
func TestResizeRunningPods_PendingPodIncluded(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodPending, inProgressConds(), res)

	server := newPodListServer([]v1.Pod{pod})
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0 (no patch needed)", result.Applied)
	}
	if result.InProgress != 1 {
		t.Errorf("InProgress = %d, want 1", result.InProgress)
	}
}

// TestResizeRunningPods_AsyncClassification verifies that conditions
// written asynchronously by the kubelet are detected on the *next* poll
// cycle via the no-patch path.
func TestResizeRunningPods_AsyncClassification(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")

	pod := makePod("pod-a", v1.PodRunning, nil, oldRes)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			p := pod
			p.Spec.Containers = append([]v1.Container(nil), pod.Spec.Containers...)
			p.Spec.Containers[0].Resources = newRes
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(podResponse(&p))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)

	// First cycle: patch accepted, but no conditions yet → Applied=1.
	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1", result.Applied)
	}
	if result.InProgress != 0 {
		t.Errorf("InProgress = %d, want 0 (conditions not visible yet)", result.InProgress)
	}

	// Second cycle: kubelet has written InProgress. Pod spec already matches
	// desired, so the no-patch path classifies it.
	pod.Spec.Containers = append([]v1.Container(nil), pod.Spec.Containers...)
	pod.Spec.Containers[0].Resources = newRes
	pod.Status.Conditions = inProgressConds()

	result = rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0 (no patch needed)", result.Applied)
	}
	if result.InProgress != 1 {
		t.Errorf("InProgress = %d, want 1", result.InProgress)
	}
}

// TestResizeRunningPods_PartialFailure_OneOfMany verifies that when one pod in
// a multi-pod workload cannot be resized within the grace period, it is
// recreated via the fallback while the OTHER pods are resized in place and
// left running.
func TestResizeRunningPods_PartialFailure_OneOfMany(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")
	readyCond := []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}

	// pod-a and pod-c still need a resize and will accept it in place.
	podA := makePod("pod-a", v1.PodRunning, readyCond, oldRes)
	podC := makePod("pod-c", v1.PodRunning, readyCond, oldRes)
	// pod-b is already at the desired spec but stuck Infeasible from a prior
	// cycle — it is the "one of many" that fails to resize within the period.
	podB := makePod("pod-b", v1.PodRunning, append(readyCond, infeasibleConds()...), newRes)

	inProgress := func(name string) *v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{{
			Type:   v1.PodResizeInProgress,
			Status: v1.ConditionTrue,
		}}, newRes)
		return &p
	}

	var deleted []string
	templatePatches := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA, podB, podC}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			// The patched pod is returned and classified by the code.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if strings.Contains(req.URL.Path, "/pod-a/resize") {
				w.Write(podResponse(inProgress("pod-a")))
			} else if strings.Contains(req.URL.Path, "/pod-c/resize") {
				w.Write(podResponse(inProgress("pod-c")))
			} else {
				w.Write(podResponse(&podA))
			}
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(inProgress("pod-a")))
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-c":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(inProgress("pod-c")))
		case req.Method == "DELETE" && strings.HasPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"):
			deleted = append(deleted, req.URL.Path)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.tracker.setNotResizedSince(types.UID("pod-b"), time.Now().Add(-10*time.Minute)) // past grace

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}
	patcher := func(resources map[string]v1.ResourceRequirements) error { templatePatches++; return nil }
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(ctx context.Context) bool { return false },
		patcher:   patcher,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: fallback,
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	result, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newRes})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.TargetPods != 3 {
		t.Errorf("TargetPods = %d, want 3", result.TargetPods)
	}
	if result.Applied != 2 {
		t.Errorf("Applied = %d, want 2 (pod-a and pod-c resized in place)", result.Applied)
	}
	if result.InProgress != 2 {
		t.Errorf("InProgress = %d, want 2", result.InProgress)
	}
	if result.Infeasible != 1 {
		t.Errorf("Infeasible = %d, want 1 (pod-b)", result.Infeasible)
	}
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1 (only pod-b)", result.Evicted)
	}
	if len(deleted) != 1 || !strings.HasSuffix(deleted[0], "/pod-b") {
		t.Errorf("deleted = %v, want exactly [pod-b]", deleted)
	}
	if templatePatches != 1 {
		t.Errorf("templatePatches = %d, want 1 (patched once, before the recreate)", templatePatches)
	}
}

// TestResizeRunningPods_SelfHealingTemplateAlreadyCurrent verifies that when a
// self-healing target's template already matches desired (the rollout was
// triggered earlier or another pod did it) but a pod is still stuck past grace,
// cpvpa does NOT report a recreate or reset the clock — it counts RecreateStuck
// and keeps the tracker entry so the wedged state stays visible.
func TestResizeRunningPods_SelfHealingTemplateAlreadyCurrent(t *testing.T) {
	newRes := cpuReq("100m")
	podA := makePod("pod-a", v1.PodRunning, infeasibleConds(), newRes)

	deleted := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA}))
		case req.Method == "DELETE" || (req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction")):
			deleted++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	// Stuck well past 3x the grace period, so the escalation branch is exercised.
	rig.tracker.setNotResizedSince(types.UID("pod-a"), time.Now().Add(-20*time.Minute))

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}
	fake := &fakeResizeTarget{
		selector:               rig.selector,
		namespace:              "test",
		clientset:              rig.client,
		selfHeals:              func(ctx context.Context) bool { return true },
		templateAlreadyCurrent: true, // PatchTemplate is a no-op -> changed == false
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: fallback,
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}

	result, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newRes})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.RecreateStuck != 1 {
		t.Errorf("RecreateStuck = %d, want 1", result.RecreateStuck)
	}
	if result.RecreateTriggered != 0 {
		t.Errorf("RecreateTriggered = %d, want 0 (no-op template patch must not count as a recreate)", result.RecreateTriggered)
	}
	if deleted != 0 {
		t.Errorf("deleted = %d, want 0 (self-healing target must never be disrupted directly)", deleted)
	}
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Errorf("tracker entry was cleared; the wedged pod's stuck duration must be retained")
	}
}

// TestResizeRunningPods_FallbackSelfHealingNoDelete verifies that for a
// self-healing target (Deployment / RollingUpdate DaemonSet) the fallback
// patches the template and lets the controller recreate the pod, WITHOUT a
// manual delete.
func TestResizeRunningPods_FallbackSelfHealingNoDelete(t *testing.T) {
	res := cpuReq("100m")
	podA := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	deleted := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA}))
		case req.Method == "DELETE":
			deleted++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, stdFallback, true)
	if result.RecreateTriggered != 1 {
		t.Errorf("RecreateTriggered = %d, want 1 (recreate handed to the controller)", result.RecreateTriggered)
	}
	if result.Evicted != 0 {
		t.Errorf("Evicted = %d, want 0 (no direct delete for a self-healing target)", result.Evicted)
	}
	if deleted != 0 {
		t.Errorf("deleted = %d, want 0 (self-healing target must not be manually deleted)", deleted)
	}
}

// TestResizeRunningPods_PersistentDeferredRecreated verifies the unified
// fallback rule: a pod stuck Deferred past the grace period is recreated.
func TestResizeRunningPods_PersistentDeferredRecreated(t *testing.T) {
	res := cpuReq("100m")
	// Spec already at desired (no-patch branch) but stuck Deferred.
	pod := makePod("pod-a", v1.PodRunning, deferredConds(), res)

	deleteCount := 0
	templatePatches := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleteCount++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}
	patcher := func(resources map[string]v1.ResourceRequirements) error { templatePatches++; return nil }
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(ctx context.Context) bool { return false },
		patcher:   patcher,
	}
	resizer := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: fallback,
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	result, err := resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": res})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Deferred != 1 {
		t.Errorf("Deferred = %d, want 1", result.Deferred)
	}
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1 (persistent Deferred should be recreated)", result.Evicted)
	}
	if deleteCount != 1 {
		t.Errorf("deleteCount = %d, want 1", deleteCount)
	}
	if templatePatches != 1 {
		t.Errorf("templatePatches = %d, want 1", templatePatches)
	}
}

// TestResizeRunningPods_TransientDeferredNotRecreated verifies the grace
// period protects a transient Deferred.
func TestResizeRunningPods_TransientDeferredNotRecreated(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, deferredConds(), res)

	deleteCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE":
			deleteCount++
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server) // tracker not pre-seeded: first time seen, age ~0

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if result.Deferred != 1 {
		t.Errorf("Deferred = %d, want 1", result.Deferred)
	}
	if result.Evicted != 0 {
		t.Errorf("Evicted = %d, want 0 (transient Deferred must not be recreated)", result.Evicted)
	}
	if deleteCount != 0 {
		t.Errorf("deleteCount = %d, want 0", deleteCount)
	}
	// And the pod is now tracked, so a later cycle past grace can act on it.
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Errorf("expected pod-a to be tracked as not resized")
	}
}

// TestResizeRunningPods_InvalidPatchNoPanic is a regression test: a synchronous
// Invalid (HTTP 422) rejection from the /resize patch must not panic the loop.
func TestResizeRunningPods_InvalidPatchNoPanic(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")

	podA := makePod("pod-a", v1.PodRunning, nil, oldRes) // /resize rejected with 422
	podB := makePod("pod-b", v1.PodRunning, nil, oldRes) // /resize succeeds

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA, podB}))
		case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/resize":
			w.WriteHeader(http.StatusUnprocessableEntity) // 422 -> apierrors.IsInvalid
		case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-b/resize":
			w.Header().Set("Content-Type", "application/json")
			body, _ := io.ReadAll(req.Body)
			patched := applyResizePatch(&podB, body)
			w.WriteHeader(http.StatusOK)
			w.Write(podResponse(&patched))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	// pod-a's 422 is counted as Rejected (not Errors); pod-b still resized.
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1 (pod-b processed after pod-a was rejected)", result.Applied)
	}
	if result.Rejected != 1 || result.Infeasible != 0 {
		t.Errorf("Rejected=%d Infeasible=%d, want 1/0 (pod-a Invalid → Rejected)", result.Rejected, result.Infeasible)
	}
	if reason, ok := rig.tracker.rejection(types.UID("pod-a"), resourcesKey(map[string]v1.ResourceRequirements{"main": newRes})); !ok || reason != rejectInvalidOther {
		t.Errorf("tracker rejection = (%q, %v), want (%q, true)", reason, ok, rejectInvalidOther)
	}
	if result.Errors != 0 {
		t.Errorf("Errors = %d, want 0", result.Errors)
	}
}

// TestResizeRunningPods_Unexpected500 verifies that an unclassified error
// (e.g. 500 Internal Server Error) counts as Errors.
func TestResizeRunningPods_Unexpected500(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, nil, oldRes)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlace, ResizeFallbackConfig{}, false)
	if result.Applied != 0 {
		t.Errorf("Applied = %d, want 0", result.Applied)
	}
	if result.Errors != 1 {
		t.Errorf("Errors = %d, want 1", result.Errors)
	}
	if result.Transient != 0 {
		t.Errorf("Transient = %d, want 0", result.Transient)
	}
}

// TestResizeRunningPods_DryRunNoFallbackDelete verifies that in dry-run mode
// an Infeasible pod past its grace period does not trigger any delete action.
func TestResizeRunningPods_DryRunNoFallbackDelete(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.runDry(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if result.Infeasible != 1 {
		t.Errorf("Infeasible = %d, want 1", result.Infeasible)
	}
	if deleted {
		t.Error("pod was deleted in dry-run mode")
	}
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Errorf("expected pod-a tracker entry to be retained in dry-run")
	}
}

// ---------------------------------------------------------------------------
// actuationState unit tests
// ---------------------------------------------------------------------------

func TestActuationState_Confirmed(t *testing.T) {
	res := reqs(t, "100m", "128Mi")
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: &res,
	}}
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": res}); got != actuationConfirmed {
		t.Errorf("actuationState = %d, want actuationConfirmed", got)
	}
}

func TestActuationState_Mismatch(t *testing.T) {
	oldRes := reqs(t, "50m", "128Mi")
	newRes := reqs(t, "100m", "128Mi")
	pod := makePod("pod-a", v1.PodRunning, nil, oldRes)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: &oldRes,
	}}
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": newRes}); got != actuationMismatch {
		t.Errorf("actuationState = %d, want actuationMismatch", got)
	}
}

func TestActuationState_NilUnknown(t *testing.T) {
	res := reqs(t, "100m", "128Mi")
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: nil,
	}}
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": res}); got != actuationUnknown {
		t.Errorf("actuationState = %d, want actuationUnknown", got)
	}
}

func TestActuationState_NotRunning(t *testing.T) {
	res := reqs(t, "100m", "128Mi")
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Waiting: &v1.ContainerStateWaiting{}},
		Resources: nil,
	}}
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": res}); got != actuationPending {
		t.Errorf("actuationState = %d, want actuationPending (not-running managed container must not vacuously confirm)", got)
	}
}

func TestActuationState_Unmanaged(t *testing.T) {
	res := reqs(t, "100m", "128Mi")
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "sidecar",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: nil,
	}}
	// Managed container "main" has no status entry yet -> actuationPending.
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": res}); got != actuationPending {
		t.Errorf("actuationState (missing managed status) = %d, want actuationPending", got)
	}
	// Once "main" is running at desired, an unmanaged sidecar with nil resources is ignored.
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, runningStatus("main", &res))
	if got := actuationState(&pod, map[string]v1.ResourceRequirements{"main": res}); got != actuationConfirmed {
		t.Errorf("actuationState (managed confirmed + unmanaged nil) = %d, want actuationConfirmed", got)
	}
}

// TestResizeRunningPods_ActuationMismatch triggers the fallback path when the
// kubelet reports stale resources (actuation mismatch) past the grace period.
func TestResizeRunningPods_ActuationMismatch(t *testing.T) {
	oldRes := cpuReq("50m")
	newRes := cpuReq("100m")

	pod := makePod("pod-a", v1.PodRunning, nil, newRes)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name:      "main",
		State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		Resources: &oldRes,
	}}

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": newRes}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if result.ActuationLag != 1 {
		t.Errorf("ActuationLag = %d, want 1", result.ActuationLag)
	}
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1", result.Evicted)
	}
	if !deleted {
		t.Error("pod was NOT deleted after actuation mismatch past grace")
	}
}

// ---------------------------------------------------------------------------
// Eviction API unit tests (T2)
// ---------------------------------------------------------------------------

func TestResizeRunningPods_EvictionSuccess(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	evicted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "POST" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/eviction":
			evicted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1", result.Evicted)
	}
	if !evicted {
		t.Error("pod was NOT evicted")
	}
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); ok {
		t.Error("tracker entry should be cleared after successful eviction")
	}
}

func TestResizeRunningPods_EvictionBlockedByPDB(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "POST" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/eviction":
			w.WriteHeader(http.StatusTooManyRequests) // 429
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.EvictionBlocked != 1 {
		t.Errorf("EvictionBlocked = %d, want 1", result.EvictionBlocked)
	}
	if result.Evicted != 0 {
		t.Errorf("Evicted = %d, want 0 (blocked eviction must not count)", result.Evicted)
	}
	if result.Errors != 0 {
		t.Errorf("Errors = %d, want 0", result.Errors)
	}
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Error("tracker entry should be retained when eviction is blocked")
	}
	if result.RecreateTriggered != 0 {
		t.Errorf("RecreateTriggered = %d, want 0", result.RecreateTriggered)
	}
}

func TestResizeRunningPods_EvictionBlockedEscalation(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "POST" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/eviction":
			w.WriteHeader(http.StatusTooManyRequests) // 429
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")
	// Pre-seed eviction blocked time so it exceeds 3× grace (15 min).
	rig.tracker.setEvictionBlockedSince(types.UID("pod-a"), time.Now().Add(-20*time.Minute))

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.EvictionBlocked != 1 {
		t.Errorf("EvictionBlocked = %d, want 1", result.EvictionBlocked)
	}
	// Escalation logs at Errorf level but does not increment Errors.
	if result.Errors != 0 {
		t.Errorf("Errors = %d, want 0", result.Errors)
	}
}

func TestResizeRunningPods_EvictionNotFound(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "POST" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/eviction":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Evicted != 0 {
		t.Errorf("Evicted = %d, want 0", result.Evicted)
	}
	if result.Errors != 0 {
		t.Errorf("Errors = %d, want 0", result.Errors)
	}
	// Tracker should be cleared because the pod is already gone.
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); ok {
		t.Error("tracker entry should be cleared when pod is NotFound")
	}
}

func TestResizeRunningPods_DeleteModeRegression(t *testing.T) {
	res := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), res)

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")

	result := rig.run(map[string]v1.ResourceRequirements{"main": res}, ResizeModeInPlaceOrRecreate, fallback, false)
	if result.Evicted != 1 {
		t.Errorf("Evicted = %d, want 1", result.Evicted)
	}
	if !deleted {
		t.Error("pod was NOT deleted in delete mode")
	}
}

// ---------------------------------------------------------------------------
// permanent rejections: local prechecks, suppression across cycles,
// Invalid-response cause mapping, and the waiting-to-start skip.
// ---------------------------------------------------------------------------

func withStatus(pod v1.Pod, css []v1.ContainerStatus) v1.Pod {
	pod.Status.ContainerStatuses = css
	return pod
}

// TestPrecheckResize pins the local replication of the API server's permanent
// /resize rejections (ValidatePodResize).
func TestPrecheckResize(t *testing.T) {
	scaleUp := cpuReq("200m")
	burstable := cpuReq("100m")
	guaranteed := v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("100Mi")},
		Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("100Mi")},
	}
	guaranteed200 := v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("200m"), v1.ResourceMemory: resource.MustParse("200Mi")},
		Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("200m"), v1.ResourceMemory: resource.MustParse("200Mi")},
	}
	capped := v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m")},
		Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("150m")},
	}

	running := []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: &burstable,
	}}
	runningNoResources := []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}},
	}}

	cappedPod := makePod("capped", v1.PodRunning, nil, capped)
	cappedPod.Spec.NodeName = "node-1"
	guaranteedPod := makePod("g", v1.PodRunning, nil, guaranteed)
	guaranteedPod.Spec.NodeName = "node-1"
	podLevel := makePod("pl", v1.PodRunning, nil, burstable)
	podLevel.Spec.Resources = &v1.ResourceRequirements{}
	staticPod := makePod("static", v1.PodRunning, nil, burstable)
	staticPod.Annotations = map[string]string{v1.MirrorPodAnnotationKey: "mirror-uid"}
	windowsPod := makePod("win", v1.PodRunning, nil, burstable)
	windowsPod.Spec.OS = &v1.PodOS{Name: v1.Windows}

	cases := []struct {
		name    string
		pod     v1.Pod
		desired map[string]v1.ResourceRequirements
		want    resizeRejection
		wantRej bool
	}{
		{
			name:    "supported node, safe resize",
			pod:     withStatus(guaranteedPod, running),
			desired: map[string]v1.ResourceRequirements{"main": guaranteed},
		},
		{
			name:    "running container without status resources (kubelet without the gate)",
			pod:     withStatus(guaranteedPod, runningNoResources),
			desired: map[string]v1.ResourceRequirements{"main": guaranteed},
			want:    rejectNodeUnsupported,
			wantRej: true,
		},
		{
			name:    "qos class change (guaranteed pod, request-only scale-down)",
			pod:     withStatus(guaranteedPod, running),
			desired: map[string]v1.ResourceRequirements{"main": cpuReq("50m")},
			want:    rejectQoSChange,
			wantRej: true,
		},
		{
			name:    "guaranteed pod scaled up with proportional limits",
			pod:     withStatus(guaranteedPod, running),
			desired: map[string]v1.ResourceRequirements{"main": guaranteed200},
		},
		{
			name:    "request above limit",
			pod:     withStatus(cappedPod, running),
			desired: map[string]v1.ResourceRequirements{"main": scaleUp},
			want:    rejectAboveLimit,
			wantRej: true,
		},
		{
			name:    "request above limit only after merging desired limits",
			pod:     withStatus(cappedPod, running),
			desired: map[string]v1.ResourceRequirements{"main": {Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("200m")}}},
			want:    rejectAboveLimit,
			wantRej: true,
		},
		{
			name:    "pod-level resources",
			pod:     withStatus(podLevel, running),
			desired: map[string]v1.ResourceRequirements{"main": scaleUp},
			want:    rejectPodLevel,
			wantRej: true,
		},
		{
			name:    "static (mirror) pod",
			pod:     withStatus(staticPod, running),
			desired: map[string]v1.ResourceRequirements{"main": scaleUp},
			want:    rejectStaticPod,
			wantRej: true,
		},
		{
			name:    "windows pod",
			pod:     withStatus(windowsPod, running),
			desired: map[string]v1.ResourceRequirements{"main": scaleUp},
			want:    rejectWindows,
			wantRej: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, rejected := precheckResize(&tc.pod, tc.desired)
			if rejected != tc.wantRej || got != tc.want {
				t.Errorf("precheckResize = (%q, %v), want (%q, %v)", got, rejected, tc.want, tc.wantRej)
			}
		})
	}
}

// TestResizeRunningPods_UnsupportedNodeSuppressed verifies that a pod on a
// node whose kubelet lacks InPlacePodVerticalScaling (running container with
// nil status.resources) is never PATCHed — not on the first poll and not on
// any later one — while still being counted and fed to the fallback clock.
func TestResizeRunningPods_UnsupportedNodeSuppressed(t *testing.T) {
	scaleUp := cpuReq("200m")
	pod := makePod("pod-a", v1.PodRunning, nil, cpuReq("100m"))
	pod.Spec.NodeName = "node-1"
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}},
	}}

	patchCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			patchCount++
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&pod))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	for cycle := 1; cycle <= 3; cycle++ {
		result := rig.run(map[string]v1.ResourceRequirements{"main": scaleUp}, ResizeModeInPlace, stdFallback, false)
		if patchCount != 0 {
			t.Fatalf("cycle %d: unsupported pod was PATCHed %d time(s), want 0", cycle, patchCount)
		}
		if result.Rejected != 1 || result.Unsupported != 1 {
			t.Errorf("cycle %d: Rejected=%d Unsupported=%d, want 1/1", cycle, result.Rejected, result.Unsupported)
		}
		if result.Infeasible != 0 {
			t.Errorf("cycle %d: Infeasible=%d, want 0 (a rejection is counted as Rejected, not Infeasible)", cycle, result.Infeasible)
		}
		if _, tracked := rig.tracker.getNotResizedSince(types.UID("pod-a")); !tracked {
			t.Errorf("cycle %d: rejection should feed the fallback clock", cycle)
		}
		if reason, ok := rig.tracker.rejection(types.UID("pod-a"), ""); !ok || reason != rejectNodeUnsupported {
			t.Errorf("cycle %d: tracker rejection = (%q, %v), want (%q, true)", cycle, reason, ok, rejectNodeUnsupported)
		}
	}
}

// TestResizeRunningPods_AtDesiredOnUnsupportedNodeConverged is the regression
// test for a recreation loop: a pod whose spec already matches desired, on a
// node without in-place support (running container, nil status.resources),
// must count as converged — never rejected, never fed to the fallback. Before
// the fix it was evicted every grace period, and so was its identically sized
// replacement. Covers the single-container case (formerly caught by the
// precheck) and the multi-container one (the actuation-unknown branch).
func TestResizeRunningPods_AtDesiredOnUnsupportedNodeConverged(t *testing.T) {
	res := cpuReq("200m")
	single := func() (v1.Pod, map[string]v1.ResourceRequirements) {
		p := makePod("pod-a", v1.PodRunning, nil, res)
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
		return p, map[string]v1.ResourceRequirements{"main": res}
	}
	multi := func() (v1.Pod, map[string]v1.ResourceRequirements) {
		p := makePod("pod-a", v1.PodRunning, nil, res)
		p.Spec.Containers = append(p.Spec.Containers, v1.Container{Name: "worker", Resources: res})
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &res), runningStatus("worker", nil)}
		return p, map[string]v1.ResourceRequirements{"main": res, "worker": res}
	}
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}

	for _, shape := range []struct {
		name string
		make func() (v1.Pod, map[string]v1.ResourceRequirements)
	}{{"single container", single}, {"multi container", multi}} {
		for _, tgt := range []struct {
			name                 string
			selfHeals, nodeBound bool
		}{
			{"bare ReplicaSet", false, false},
			{"Deployment", true, false},
			{"OnDelete DaemonSet", false, true},
			{"RollingUpdate DaemonSet", true, true},
		} {
			t.Run(shape.name+"/"+tgt.name, func(t *testing.T) {
				warnings := countWarnings(t)
				pod, desired := shape.make()
				pod.Spec.NodeName = "old-node"
				var patches, disruptions, templatePatches int
				server := recordingPodServer(&pod, &patches, &disruptions)
				defer server.Close()
				rig := newResizeRig(t, server)
				rig.pastGrace("pod-a")
				target := &fakeResizeTarget{
					selector: rig.selector, namespace: "test", clientset: rig.client,
					selfHeals: func(context.Context) bool { return tgt.selfHeals },
					patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
					nodeBound: tgt.nodeBound,
				}
				r := &podResizer{
					resizeMode: ResizeModeInPlaceOrRecreate, fallbackConfig: fallback,
					clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker,
				}
				for cycle := 0; cycle < 3; cycle++ {
					result, err := r.resizeRunningPods(context.Background(), target, desired)
					if err != nil {
						t.Fatalf("cycle %d: %v", cycle, err)
					}
					if result.ActuationUnknown != 1 || result.Rejected != 0 || result.Unsupported != 0 {
						t.Errorf("cycle %d: ActuationUnknown=%d Rejected=%d Unsupported=%d, want 1/0/0",
							cycle, result.ActuationUnknown, result.Rejected, result.Unsupported)
					}
				}
				if disruptions != 0 || templatePatches != 0 || patches != 0 {
					t.Errorf("disruptions=%d templatePatches=%d /resize=%d over 3 polls, want 0/0/0",
						disruptions, templatePatches, patches)
				}
				if _, tracked := rig.tracker.getNotResizedSince(types.UID("pod-a")); tracked {
					t.Error("a converged pod must not stay on the fallback clock")
				}
				if *warnings != 0 {
					t.Errorf("warnings = %d, want 0", *warnings)
				}
			})
		}
	}
}

// TestResizeRunningPods_ScheduledWaitingToStartSkipped verifies the pending-pod
// fix keeps unscheduled pods patchable (the scheduler uses the new values)
// while a scheduled pod with nothing running is skipped until it starts.
func TestResizeRunningPods_ScheduledWaitingToStartSkipped(t *testing.T) {
	scaleUp := cpuReq("200m")
	scheduled := makePod("scheduled", v1.PodRunning, nil, cpuReq("100m"))
	scheduled.Spec.NodeName = "node-1"
	scheduled.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{}},
	}}
	unscheduled := makePod("unscheduled", v1.PodPending, nil, cpuReq("100m")) // no NodeName, no statuses

	patchCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{scheduled, unscheduled}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			patchCount++
			w.Header().Set("Content-Type", "application/json")
			body, _ := io.ReadAll(req.Body)
			patched := applyResizePatch(&unscheduled, body)
			w.Write(podResponse(&patched))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	result := rig.run(map[string]v1.ResourceRequirements{"main": scaleUp}, ResizeModeInPlace, stdFallback, false)
	if patchCount != 1 {
		t.Errorf("PATCH count = %d, want 1 (unscheduled pod only)", patchCount)
	}
	if result.WaitingToStart != 1 {
		t.Errorf("WaitingToStart = %d, want 1", result.WaitingToStart)
	}
	if result.Applied != 1 {
		t.Errorf("Applied = %d, want 1", result.Applied)
	}
}

// TestResizeRunningPods_Invalid422CauseMapped verifies that a real API-server
// 422 whose message names a known permanent cause is recorded as a rejection,
// so later cycles stop PATCHing that pod.
func TestResizeRunningPods_Invalid422CauseMapped(t *testing.T) {
	scaleUp := cpuReq("200m")
	pod := makePod("pod-a", v1.PodRunning, nil, cpuReq("100m"))
	pod.Spec.NodeName = "node-1"
	stRes := cpuReq("100m")
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: &stRes,
	}}

	status := metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   "Failure",
		Message:  "Pod Resize pod-a: Pod running on node without support for resize",
		Reason:   metav1.StatusReasonInvalid,
		Code:     http.StatusUnprocessableEntity,
		Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{
			Type:    metav1.CauseTypeFieldValueInvalid,
			Message: "Unsupported node: no support for resize",
			Field:   "spec.containers[0].resources",
		}}},
	}
	statusBody, _ := json.Marshal(&status)

	patchCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			patchCount++
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnprocessableEntity)
			w.Write(statusBody)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	for cycle := 1; cycle <= 2; cycle++ {
		result := rig.run(map[string]v1.ResourceRequirements{"main": scaleUp}, ResizeModeInPlace, stdFallback, false)
		if result.Rejected != 1 || result.Unsupported != 1 {
			t.Errorf("cycle %d: Rejected=%d Unsupported=%d, want 1/1", cycle, result.Rejected, result.Unsupported)
		}
	}
	if patchCount != 1 {
		t.Errorf("PATCH count = %d, want 1 (the 422 cause must suppress later attempts)", patchCount)
	}
	if reason, ok := rig.tracker.rejection(types.UID("pod-a"), ""); !ok || reason != rejectNodeUnsupported {
		t.Errorf("tracker rejection = (%q, %v), want (%q, true)", reason, ok, rejectNodeUnsupported)
	}
}

// TestResizeTracker_RejectionWarnOnce pins the once-per-(pod, reason) warning
// semantics of setRejection.
func TestResizeTracker_RejectionWarnOnce(t *testing.T) {
	tr := newResizeTracker()
	uid := types.UID("pod-a")
	if !tr.setRejection(uid, rejectNodeUnsupported, "") {
		t.Error("first setRejection should report warn=true")
	}
	if tr.setRejection(uid, rejectNodeUnsupported, "") {
		t.Error("repeat setRejection with the same reason should not warn")
	}
	if !tr.setRejection(uid, rejectQoSChange, "") {
		t.Error("setRejection with a changed reason should warn")
	}
	tr.clear(uid)
	if !tr.setRejection(uid, rejectNodeUnsupported, "") {
		t.Error("setRejection after clear should warn")
	}
}

// ---------------------------------------------------------------------------
// node-bound fallback guard
// ---------------------------------------------------------------------------

// runNodeBound runs resizeRunningPods against a node-bound fake target.
func runNodeBound(t *testing.T, rig *resizeRig, selfHeals bool, desired map[string]v1.ResourceRequirements, mode ResizeMode, fallback ResizeFallbackConfig, patcherCalls *int) resizeResult {
	t.Helper()
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(ctx context.Context) bool { return selfHeals },
		patcher:   func(map[string]v1.ResourceRequirements) error { *patcherCalls++; return nil },
		nodeBound: true,
	}
	r := &podResizer{
		resizeMode:     mode,
		fallbackConfig: fallback,
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	result, err := r.resizeRunningPods(context.Background(), fake, desired)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return result
}

// TestResizeRunningPods_NodeBoundInfeasibleNotDisrupted verifies that a stuck
// Infeasible pod on a node-bound target (OnDelete DaemonSet) is never
// disrupted: the replacement would ask the same node for the same resources
// and stay Pending, leaving the node without its agent.
func TestResizeRunningPods_NodeBoundInfeasibleNotDisrupted(t *testing.T) {
	desired := cpuReq("200m")
	pod := makePod("ds-node-a", v1.PodRunning, infeasibleConds(), desired) // spec already at desired: no patch
	pod.Spec.NodeName = "node-small"
	res := cpuReq("100m") // still at old resources (unactuated)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: &res,
	}}

	disruptCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/ds-node-a":
			disruptCount++
			w.WriteHeader(http.StatusOK)
		case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			disruptCount++
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	rig := newResizeRig(t, server)
	rig.pastGrace("ds-node-a")

	patcherCalls := 0
	result := runNodeBound(t, rig, false, map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate, fallback, &patcherCalls)
	if disruptCount != 0 {
		t.Errorf("node-bound Infeasible pod was disrupted %d time(s), want 0", disruptCount)
	}
	if result.FallbackSkippedNodeBound != 1 {
		t.Errorf("FallbackSkippedNodeBound = %d, want 1", result.FallbackSkippedNodeBound)
	}
	if result.Evicted != 0 {
		t.Errorf("Evicted = %d, want 0", result.Evicted)
	}
}

// TestResizeRunningPods_NodeBoundSelfHealingNoTemplatePatch verifies that the
// guard also covers the self-healing path: a RollingUpdate DaemonSet with a
// stuck Infeasible pod gets no template patch — the rollout would delete the
// pod and the replacement would stay Pending on the same node.
func TestResizeRunningPods_NodeBoundSelfHealingNoTemplatePatch(t *testing.T) {
	desired := cpuReq("200m")
	pod := makePod("ds-node-a", v1.PodRunning, infeasibleConds(), desired)
	pod.Spec.NodeName = "node-small"
	res := cpuReq("100m") // still at old resources (unactuated)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: &res,
	}}

	server := newPodListServer([]v1.Pod{pod})
	defer server.Close()

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1}
	rig := newResizeRig(t, server)
	rig.pastGrace("ds-node-a")

	patcherCalls := 0
	result := runNodeBound(t, rig, true, map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate, fallback, &patcherCalls)
	if patcherCalls != 0 {
		t.Errorf("template patched %d time(s) for node-bound Infeasible pod, want 0", patcherCalls)
	}
	if result.FallbackSkippedNodeBound != 1 || result.Evicted != 0 {
		t.Errorf("FallbackSkippedNodeBound=%d Evicted=%d, want 1/0", result.FallbackSkippedNodeBound, result.Evicted)
	}
}

// TestResizeRunningPods_NodeBoundActuationErrorStillEvicted verifies the
// exemption: an actuation error (PodResizeInProgress, reason Error) means the
// pod's current allocation already fits the node, so recreating a node-bound
// pod is safe and still happens.
func TestResizeRunningPods_NodeBoundActuationErrorStillEvicted(t *testing.T) {
	desired := cpuReq("200m")
	errConds := []v1.PodCondition{{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, Reason: v1.PodReasonError}}
	pod := makePod("ds-node-a", v1.PodRunning, errConds, desired)
	pod.Spec.NodeName = "node-ok"
	res := cpuReq("100m") // still at old resources (unactuated)
	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: &res,
	}}

	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "DELETE" && req.URL.Path == "/api/v1/namespaces/test/pods/ds-node-a":
			deleted = true
			w.WriteHeader(http.StatusOK)
		default:
			if !serveNodeFit(w, req, "4", "8Gi", nil) {
				w.WriteHeader(http.StatusNotFound)
			}
		}
	}))
	defer server.Close()

	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	rig := newResizeRig(t, server)
	rig.pastGrace("ds-node-a")

	patcherCalls := 0
	result := runNodeBound(t, rig, false, map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate, fallback, &patcherCalls)
	if !deleted {
		t.Error("actuation-error pod should still be recreated on a node-bound target")
	}
	if result.Evicted != 1 || result.FallbackSkippedNodeBound != 0 {
		t.Errorf("Evicted=%d FallbackSkippedNodeBound=%d, want 1/0", result.Evicted, result.FallbackSkippedNodeBound)
	}
}

// ---------------------------------------------------------------------------
// rejection follow-ups: warn-once wiring, desired-dependent re-evaluation,
// node-bound recreation of rejected pods, crash-looping pods
// ---------------------------------------------------------------------------

// countWarnings swaps the rejection warning sink for a counter for the
// duration of the test.
func countWarnings(t *testing.T) *int {
	t.Helper()
	n := 0
	orig := logWarningf
	logWarningf = func(format string, args ...interface{}) { n++ }
	t.Cleanup(func() { logWarningf = orig })
	return &n
}

// recordingPodServer serves one pod and counts /resize PATCHes and
// disruptions (eviction or delete).
func recordingPodServer(pod *v1.Pod, patches, disruptions *int) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{*pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			*patches++
			body, _ := io.ReadAll(req.Body)
			patched := applyResizePatch(pod, body)
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&patched))
		case req.Method == "DELETE", req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			*disruptions++
			w.WriteHeader(http.StatusCreated)
		default:
			if !serveNodeFit(w, req, "4", "8Gi", nil) {
				w.WriteHeader(http.StatusNotFound)
			}
		}
	}))
}

// applyResizePatch returns a copy of pod with a /resize patch body's
// container resources applied, like the API server's response. The listed
// pod is left unchanged, so the next poll sees the pre-patch state.
func applyResizePatch(pod *v1.Pod, body []byte) v1.Pod {
	var patch struct {
		Spec struct {
			Containers []struct {
				Name      string                  `json:"name"`
				Resources v1.ResourceRequirements `json:"resources"`
			} `json:"containers"`
		} `json:"spec"`
	}
	out := *pod.DeepCopy()
	if err := json.Unmarshal(body, &patch); err != nil {
		return out
	}
	for _, pc := range patch.Spec.Containers {
		for i := range out.Spec.Containers {
			c := &out.Spec.Containers[i]
			if c.Name != pc.Name {
				continue
			}
			c.Resources.Requests = mergeResourceList(c.Resources.Requests, pc.Resources.Requests)
			c.Resources.Limits = mergeResourceList(c.Resources.Limits, pc.Resources.Limits)
		}
	}
	return out
}

func runningStatus(name string, res *v1.ResourceRequirements) v1.ContainerStatus {
	return v1.ContainerStatus{Name: name, State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}, Resources: res}
}

// TestResizeRunningPods_RejectionWarnsOnceAcrossPolls pins the wiring, not
// just the tracker: a rejected pod emits exactly one warning over several
// polls.
func TestResizeRunningPods_RejectionWarnsOnceAcrossPolls(t *testing.T) {
	t.Run("precheck", func(t *testing.T) {
		warnings := countWarnings(t)
		pod := makePod("pod-a", v1.PodRunning, nil, cpuReq("100m"))
		pod.Spec.NodeName = "node-1"
		pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
		var patches, disruptions int
		server := recordingPodServer(&pod, &patches, &disruptions)
		defer server.Close()

		rig := newResizeRig(t, server)
		for cycle := 0; cycle < 3; cycle++ {
			rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlace, stdFallback, false)
		}
		if *warnings != 1 {
			t.Errorf("warnings over 3 polls = %d, want 1", *warnings)
		}
	})
}

// TestResizeRunningPods_DesiredDependentRejectionReevaluated verifies that a
// rejection tied to the desired values (request above limit) is dropped once
// the desired values change and become valid, while a repeat of the same
// rejection does not warn again.
func TestResizeRunningPods_DesiredDependentRejectionReevaluated(t *testing.T) {
	warnings := countWarnings(t)
	res := cpuReq("100m")
	res.Limits = v1.ResourceList{v1.ResourceCPU: resource.MustParse("500m")}
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Spec.NodeName = "node-1"
	stRes := res
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &stRes)}
	var patches, disruptions int
	server := recordingPodServer(&pod, &patches, &disruptions)
	defer server.Close()

	rig := newResizeRig(t, server)
	tooBig := map[string]v1.ResourceRequirements{"main": cpuReq("600m")}
	fits := map[string]v1.ResourceRequirements{"main": cpuReq("300m")}

	if r := rig.run(tooBig, ResizeModeInPlace, stdFallback, false); r.Rejected != 1 || patches != 0 {
		t.Fatalf("above-limit target: Rejected=%d patches=%d, want 1/0", r.Rejected, patches)
	}
	if r := rig.run(tooBig, ResizeModeInPlace, stdFallback, false); r.Rejected != 1 || patches != 0 {
		t.Fatalf("same target again: Rejected=%d patches=%d, want 1/0", r.Rejected, patches)
	}
	if *warnings != 1 {
		t.Errorf("warnings = %d, want 1", *warnings)
	}
	if r := rig.run(fits, ResizeModeInPlace, stdFallback, false); r.Rejected != 0 || patches != 1 {
		t.Errorf("valid target: Rejected=%d patches=%d, want 0/1 (stale rejection must not stick)", r.Rejected, patches)
	}
}

// TestResizeRunningPods_NodeBoundRejectedStillRecreated verifies that the
// node-bound guard only blocks kubelet-reported Deferred/Infeasible: a
// DaemonSet pod on a node without in-place support is recreated after the
// grace period, since recreation is the only way it converges.
func TestResizeRunningPods_NodeBoundRejectedStillRecreated(t *testing.T) {
	pod := makePod("ds-a", v1.PodRunning, nil, cpuReq("100m"))
	pod.Spec.NodeName = "old-node"
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
	var patches, disruptions int
	server := recordingPodServer(&pod, &patches, &disruptions)
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("ds-a")
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
	calls := 0
	result := runNodeBound(t, rig, false, map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlaceOrRecreate, fallback, &calls)
	if result.FallbackSkippedNodeBound != 0 {
		t.Errorf("FallbackSkippedNodeBound = %d, want 0 (a rejection carries no node-fit signal)", result.FallbackSkippedNodeBound)
	}
	if disruptions != 1 || result.Evicted != 1 {
		t.Errorf("disruptions=%d Evicted=%d, want 1/1", disruptions, result.Evicted)
	}
	if patches != 0 {
		t.Errorf("/resize patches = %d, want 0", patches)
	}
}

// TestResizeRunningPods_CrashLoopingPodPatched verifies that a scheduled pod
// with nothing running is skipped only if it never started: a crash-looping
// pod (restarted before, waiting now) is resized so its next restart picks
// up the new size.
func TestResizeRunningPods_CrashLoopingPodPatched(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restarts    int32
		wantPatches int
		wantWaiting int
	}{
		{name: "never started", restarts: 0, wantPatches: 0, wantWaiting: 1},
		{name: "crash looping", restarts: 3, wantPatches: 1, wantWaiting: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := makePod("pod-a", v1.PodRunning, nil, cpuReq("100m"))
			pod.Spec.NodeName = "node-1"
			pod.Status.ContainerStatuses = []v1.ContainerStatus{{
				Name:         "main",
				State:        v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				RestartCount: tc.restarts,
			}}
			var patches, disruptions int
			server := recordingPodServer(&pod, &patches, &disruptions)
			defer server.Close()

			rig := newResizeRig(t, server)
			result := rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlace, stdFallback, false)
			if patches != tc.wantPatches || result.WaitingToStart != tc.wantWaiting {
				t.Errorf("patches=%d WaitingToStart=%d, want %d/%d", patches, result.WaitingToStart, tc.wantPatches, tc.wantWaiting)
			}
		})
	}
}

// TestResizeRunningPods_InPlaceNeverDisrupts pins the InPlace contract: no
// matter why a pod is stuck, or for how long, InPlace mode never evicts,
// deletes, or patches the template to trigger a rollout — recreation is
// InPlaceOrRecreate's job. Each case is also run in InPlaceOrRecreate (on a
// target that is not node-bound) to prove the setup really reaches the
// fallback, so the InPlace assertions are not vacuous.
func TestResizeRunningPods_InPlaceNeverDisrupts(t *testing.T) {
	old, desired := cpuReq("100m"), cpuReq("200m")
	actuationErr := []v1.PodCondition{{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, Reason: v1.PodReasonError}}

	cases := []struct {
		name string
		pod  func() v1.Pod
	}{
		{"rejected: node without in-place support", func() v1.Pod {
			p := makePod("pod-a", v1.PodRunning, nil, old)
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
			return p
		}},
		{"infeasible", func() v1.Pod {
			p := makePod("pod-a", v1.PodRunning, infeasibleConds(), desired)
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
			return p
		}},
		{"deferred", func() v1.Pod {
			p := makePod("pod-a", v1.PodRunning, deferredConds(), desired)
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
			return p
		}},
		{"in progress with actuation error", func() v1.Pod {
			p := makePod("pod-a", v1.PodRunning, actuationErr, desired)
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
			return p
		}},
		{"actuation mismatch", func() v1.Pod {
			p := makePod("pod-a", v1.PodRunning, nil, desired)
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
			return p
		}},
	}
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}

	// run polls three times, the pod past the grace period from the start,
	// and returns /resize patches, disruptions and template patches.
	run := func(t *testing.T, pod v1.Pod, mode ResizeMode, selfHeals, nodeBound bool) (patches, disruptions, templatePatches int) {
		t.Helper()
		pod.Spec.NodeName = "node-1"
		server := recordingPodServer(&pod, &patches, &disruptions)
		defer server.Close()
		rig := newResizeRig(t, server)
		rig.pastGrace("pod-a")
		target := &fakeResizeTarget{
			selector:  rig.selector,
			namespace: "test",
			clientset: rig.client,
			selfHeals: func(context.Context) bool { return selfHeals },
			patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
			nodeBound: nodeBound,
		}
		r := &podResizer{
			resizeMode:     mode,
			fallbackConfig: fallback,
			clock:          clock.RealClock{},
			clientset:      rig.client,
			tracker:        rig.tracker,
		}
		for cycle := 0; cycle < 3; cycle++ {
			if _, err := r.resizeRunningPods(context.Background(), target, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("cycle %d: %v", cycle, err)
			}
		}
		return patches, disruptions, templatePatches
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, target := range []struct {
				name                 string
				selfHeals, nodeBound bool
			}{
				{"bare ReplicaSet / OnDelete", false, false},
				{"Deployment / RollingUpdate", true, false},
				{"OnDelete DaemonSet", false, true},
				{"RollingUpdate DaemonSet", true, true},
			} {
				t.Run(target.name, func(t *testing.T) {
					patches, disruptions, templatePatches := run(t, tc.pod(), ResizeModeInPlace, target.selfHeals, target.nodeBound)
					if disruptions != 0 || templatePatches != 0 {
						t.Errorf("InPlace: disruptions=%d templatePatches=%d over 3 polls past grace, want 0/0", disruptions, templatePatches)
					}
					if patches != 0 {
						t.Errorf("InPlace: /resize patches=%d, want 0 (pod is stuck, spec already at desired or rejected)", patches)
					}

					if target.nodeBound {
						return // the node-bound guard is covered by the NodeBound* tests
					}
					_, disruptions, templatePatches = run(t, tc.pod(), ResizeModeInPlaceOrRecreate, target.selfHeals, target.nodeBound)
					if disruptions+templatePatches == 0 {
						t.Errorf("control: InPlaceOrRecreate did not fall back (disruptions=%d templatePatches=%d) — setup does not reach the fallback", disruptions, templatePatches)
					}
				})
			}
		})
	}
}

// TestResizeRunningPods_RepatchGraceClockOnStuckPod covers F18: re-patching a
// pod the kubelet already reported as not fitting keeps the fallback clock
// when no value went down (the resize got no easier), so a flapping target
// cannot postpone the fallback forever; any decrease restarts the clock.
// No fallback fires on the same cycle as the fresh PATCH (kubelet has not
// observed it yet); on the next cycle with persistent failure, a kept clock
// disrupts immediately while a restarted clock waits for a new grace period.
func TestResizeRunningPods_RepatchGraceClockOnStuckPod(t *testing.T) {
	for _, tc := range []struct {
		name          string
		conds         []v1.PodCondition
		next          v1.ResourceRequirements
		wantKept      bool
		wantDisrupted int
	}{
		{"infeasible, target rises", infeasibleConds(), cpuReq("300m"), true, 1},
		{"deferred, target rises", deferredConds(), cpuReq("300m"), true, 1},
		{"infeasible, target falls", infeasibleConds(), cpuReq("150m"), false, 0},
		{"infeasible, cpu rises but limit falls", infeasibleConds(), v1.ResourceRequirements{
			Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("300m")},
			Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("400m")},
		}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur := cpuReq("200m")
			cur.Limits = v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
			pod := makePod("pod-a", v1.PodRunning, tc.conds, cur)
			pod.Spec.NodeName = "node-1"
			old := cpuReq("100m")
			pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
			var patches, disruptions int
			server := recordingPodServer(&pod, &patches, &disruptions)
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			seeded, _ := rig.tracker.getNotResizedSince(types.UID("pod-a"))
			fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}

			// Cycle 1: PATCH /resize accepted; never disrupt on the same cycle.
			rig.run(map[string]v1.ResourceRequirements{"main": tc.next}, ResizeModeInPlaceOrRecreate, fallback, false)
			if patches != 1 {
				t.Fatalf("cycle 1: /resize patches = %d, want 1", patches)
			}
			if disruptions != 0 {
				t.Fatalf("cycle 1: disruptions = %d, want 0 (must not fall back on the same cycle as PATCH)", disruptions)
			}
			if tc.wantKept {
				if got, _ := rig.tracker.getNotResizedSince(types.UID("pod-a")); !got.Equal(seeded) {
					t.Errorf("cycle 1: grace clock = %v, want preserved %v", got, seeded)
				}
			} else {
				got, tracked := rig.tracker.getNotResizedSince(types.UID("pod-a"))
				if !tracked || !got.After(seeded) {
					t.Errorf("cycle 1: grace clock = (%v, tracked=%v), want restarted after %v", got, tracked, seeded)
				}
			}

			// Cycle 2: pod spec now reflects patched resources; kubelet still reports failure.
			pod.Spec.Containers[0].Resources.Requests = mergeResourceList(pod.Spec.Containers[0].Resources.Requests, tc.next.Requests)
			pod.Spec.Containers[0].Resources.Limits = mergeResourceList(pod.Spec.Containers[0].Resources.Limits, tc.next.Limits)
			rig.run(map[string]v1.ResourceRequirements{"main": tc.next}, ResizeModeInPlaceOrRecreate, fallback, false)
			if disruptions != tc.wantDisrupted {
				t.Errorf("cycle 2: disruptions = %d, want %d", disruptions, tc.wantDisrupted)
			}
		})
	}
}

// TestResizeRunningPods_UnrecognizedInvalidRejected verifies the handling of a
// 422 whose cause cpvpa does not recognize: it is a rejection (counted, the
// cause warned once, no re-PATCH while the desired values stay the same),
// re-checked when they change, and — carrying no node-fit signal — it does
// not trigger the node-bound guard, so the fallback can still recreate.
func TestResizeRunningPods_UnrecognizedInvalidRejected(t *testing.T) {
	status := metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   metav1.StatusFailure,
		Message:  "Pod \"pod-a\" is invalid: spec: Forbidden: something new",
		Reason:   metav1.StatusReasonInvalid,
		Code:     http.StatusUnprocessableEntity,
		Details:  &metav1.StatusDetails{Causes: []metav1.StatusCause{{Message: "something new"}}},
	}
	statusBody, _ := json.Marshal(&status)
	newPod := func() v1.Pod {
		p := makePod("pod-a", v1.PodRunning, nil, cpuReq("100m"))
		p.Spec.NodeName = "node-1"
		res := cpuReq("100m")
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &res)}
		return p
	}
	serve := func(pod *v1.Pod, patches, disruptions *int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
				w.Header().Set("Content-Type", "application/json")
				w.Write(podListResponse([]v1.Pod{*pod}))
			case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
				*patches++
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				w.Write(statusBody)
			case req.Method == "DELETE", req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
				*disruptions++
				w.WriteHeader(http.StatusCreated)
			default:
				if !serveNodeFit(w, req, "4", "8Gi", nil) {
					w.WriteHeader(http.StatusNotFound)
				}
			}
		}))
	}

	t.Run("rejected, warned once, re-checked on change", func(t *testing.T) {
		var warned []string
		orig := logWarningf
		logWarningf = func(format string, args ...interface{}) { warned = append(warned, fmt.Sprintf(format, args...)) }
		t.Cleanup(func() { logWarningf = orig })

		pod := newPod()
		var patches, disruptions int
		server := serve(&pod, &patches, &disruptions)
		defer server.Close()
		rig := newResizeRig(t, server)

		for cycle := 0; cycle < 3; cycle++ {
			r := rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlace, stdFallback, false)
			if r.Rejected != 1 || r.Infeasible != 0 || r.Errors != 0 {
				t.Errorf("cycle %d: Rejected=%d Infeasible=%d Errors=%d, want 1/0/0", cycle, r.Rejected, r.Infeasible, r.Errors)
			}
		}
		if patches != 1 {
			t.Errorf("/resize patches over 3 polls = %d, want 1 (not re-sent while desired is unchanged)", patches)
		}
		causeLogged := false
		for _, w := range warned {
			causeLogged = causeLogged || strings.Contains(w, "something new")
		}
		if !causeLogged || len(warned) != 2 {
			t.Errorf("warnings = %q, want the rejection plus one line with the API cause", warned)
		}
		rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("300m")}, ResizeModeInPlace, stdFallback, false)
		if patches != 2 {
			t.Errorf("/resize patches after the target changed = %d, want 2 (re-checked)", patches)
		}
	})

	t.Run("node-bound target is still recreated", func(t *testing.T) {
		pod := newPod()
		var patches, disruptions int
		server := serve(&pod, &patches, &disruptions)
		defer server.Close()
		rig := newResizeRig(t, server)
		rig.pastGrace("pod-a")
		fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}
		calls := 0
		result := runNodeBound(t, rig, false, map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlaceOrRecreate, fallback, &calls)
		if result.FallbackSkippedNodeBound != 0 || disruptions != 1 {
			t.Errorf("FallbackSkippedNodeBound=%d disruptions=%d, want 0/1", result.FallbackSkippedNodeBound, disruptions)
		}
	})
}

// ---------------------------------------------------------------------------
// F4: another resizer / admission mutation
// ---------------------------------------------------------------------------

// ownedFields builds a managedFields entry in which manager owns the given
// resources fields ("requests.cpu", "limits.memory", ...) of container "main",
// encoded the way the API server does.
func ownedFields(t *testing.T, manager, subresource string, fields ...string) metav1.ManagedFieldsEntry {
	t.Helper()
	paths := make([]fieldpath.Path, 0, len(fields))
	for _, f := range fields {
		kind, res, _ := strings.Cut(f, ".")
		paths = append(paths, fieldpath.MakePathOrDie("spec", "containers", fieldpath.KeyByFields("name", "main"), "resources", kind, res))
	}
	raw, err := fieldpath.NewSet(paths...).ToJSON()
	if err != nil {
		t.Fatal(err)
	}
	return metav1.ManagedFieldsEntry{
		Manager: manager, Operation: metav1.ManagedFieldsOperationUpdate, Subresource: subresource,
		FieldsType: "FieldsV1", FieldsV1: &metav1.FieldsV1{Raw: raw},
	}
}

// conflictPod is a running pod at cpu=200m/memory=64Mi on a supporting node.
func conflictPod(managed ...metav1.ManagedFieldsEntry) v1.Pod {
	res := v1.ResourceRequirements{Requests: v1.ResourceList{
		v1.ResourceCPU: resource.MustParse("200m"), v1.ResourceMemory: resource.MustParse("64Mi"),
	}}
	p := makePod("pod-a", v1.PodRunning, nil, res)
	p.Spec.NodeName = "node-1"
	p.ManagedFields = managed
	st := res
	p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &st)}
	return p
}

func cpuMem(cpu, mem string) map[string]v1.ResourceRequirements {
	return map[string]v1.ResourceRequirements{"main": {Requests: v1.ResourceList{
		v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(mem),
	}}}
}

// conflictRig runs resizeRunningPods against one listed pod, recording /resize
// PATCHes (with their fieldManager) and disruptions. respond, if set, builds
// the PATCH response; by default the patch is applied like the API server does.
type conflictRig struct {
	t            *testing.T
	rig          *resizeRig
	patches      int
	disruptions  int
	fieldManager []string
	resizer      *podResizer
	failPatches  int // the next N /resize PATCHes return 409 Conflict
}

func newConflictRig(t *testing.T, pod *v1.Pod, policy ConflictPolicy, mode ResizeMode, respond func(body []byte) v1.Pod) *conflictRig {
	t.Helper()
	cr := &conflictRig{t: t}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{*pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			cr.patches++
			cr.fieldManager = append(cr.fieldManager, req.URL.Query().Get("fieldManager"))
			if cr.failPatches > 0 {
				cr.failPatches--
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Conflict","code":409}`))
				return
			}
			body, _ := io.ReadAll(req.Body)
			out := applyResizePatch(pod, body)
			if respond != nil {
				out = respond(body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&out))
		case req.Method == "DELETE", req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			cr.disruptions++
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	cr.rig = newResizeRig(t, server)
	cr.resizer = &podResizer{
		resizeMode:     mode,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete},
		clock:          clock.RealClock{},
		clientset:      cr.rig.client,
		tracker:        cr.rig.tracker,
		onConflict:     policy,
	}
	return cr
}

func (cr *conflictRig) run(desired map[string]v1.ResourceRequirements) resizeResult {
	cr.t.Helper()
	target := &fakeResizeTarget{
		selector: cr.rig.selector, namespace: "test", clientset: cr.rig.client,
		selfHeals: func(context.Context) bool { return false },
		patcher:   func(map[string]v1.ResourceRequirements) error { return nil },
	}
	result, err := cr.resizer.resizeRunningPods(context.Background(), target, desired)
	if err != nil {
		cr.t.Fatal(err)
	}
	return result
}

// TestResizeRunningPods_YieldsToOtherResizer: a field cpvpa wants to change
// was last resized by another manager. cpvpa leaves the pod alone (no PATCH,
// warned once, counted every poll) and never recreates it, even in
// InPlaceOrRecreate past the grace period.
func TestResizeRunningPods_YieldsToOtherResizer(t *testing.T) {
	warnings := countWarnings(t)
	pod := conflictPod(
		ownedFields(t, "kube-controller-manager", "", "requests.memory"),
		ownedFields(t, "vpa-updater", "resize", "requests.cpu"),
	)
	cr := newConflictRig(t, &pod, "", ResizeModeInPlaceOrRecreate, nil) // "" = default = yield
	cr.rig.pastGrace("pod-a")

	for cycle := 0; cycle < 3; cycle++ {
		if r := cr.run(cpuMem("300m", "64Mi")); r.ExternalConflict != 1 || r.Applied != 0 {
			t.Errorf("cycle %d: ExternalConflict=%d Applied=%d, want 1/0", cycle, r.ExternalConflict, r.Applied)
		}
		// Already on the first poll: a stale clock would survive until cpvpa
		// takes the fields back, and could fire the fallback right then.
		if _, tracked := cr.rig.tracker.getNotResizedSince(types.UID("pod-a")); tracked {
			t.Errorf("cycle %d: a yielded pod must not stay on the fallback clock", cycle)
		}
	}
	if cr.patches != 0 || cr.disruptions != 0 {
		t.Errorf("patches=%d disruptions=%d over 3 polls, want 0/0", cr.patches, cr.disruptions)
	}
	if *warnings != 1 {
		t.Errorf("warnings = %d, want 1", *warnings)
	}
	if _, tracked := cr.rig.tracker.getNotResizedSince(types.UID("pod-a")); tracked {
		t.Error("a yielded pod must not stay on the fallback clock")
	}
}

// TestResizeRunningPods_TakesFieldsBackOnceWhenDesiredChanges: after the
// desired values change, cpvpa re-applies once; if the other resizer then
// holds the field again (the listed pod still shows its ownership), cpvpa
// yields again instead of fighting.
func TestResizeRunningPods_TakesFieldsBackOnceWhenDesiredChanges(t *testing.T) {
	warnings := countWarnings(t)
	pod := conflictPod(ownedFields(t, "vpa-updater", "resize", "requests.cpu"))
	cr := newConflictRig(t, &pod, ConflictYield, ResizeModeInPlace, nil)

	cr.run(cpuMem("300m", "64Mi")) // yield
	cr.run(cpuMem("400m", "64Mi")) // desired changed: take back once
	if cr.patches != 1 {
		t.Fatalf("patches after the desired change = %d, want 1", cr.patches)
	}
	cr.run(cpuMem("400m", "64Mi")) // still owned by vpa-updater: yield again
	cr.run(cpuMem("400m", "64Mi"))
	if cr.patches != 1 {
		t.Errorf("patches = %d, want 1 (one take-back per desired change)", cr.patches)
	}
	if *warnings != 2 {
		t.Errorf("warnings = %d, want 2 (first conflict, and again after the take-back)", *warnings)
	}
}

// TestResizeRunningPods_NotAConflict covers ownership that must not count as
// another resizer: the pod's creator, cpvpa's own earlier resize, and another
// resizer owning only a field that already matches desired.
func TestResizeRunningPods_NotAConflict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		managed []metav1.ManagedFieldsEntry
	}{
		{"creator owns everything", []metav1.ManagedFieldsEntry{ownedFields(t, "kube-controller-manager", "", "requests.cpu", "requests.memory")}},
		{"cpvpa's own earlier resize", []metav1.ManagedFieldsEntry{ownedFields(t, FieldManager, "resize", "requests.cpu")}},
		{"other resizer owns a matching field", []metav1.ManagedFieldsEntry{
			ownedFields(t, "kube-controller-manager", "", "requests.cpu"),
			ownedFields(t, "vpa-updater", "resize", "requests.memory"),
		}},
		{"other manager without the resize subresource", []metav1.ManagedFieldsEntry{ownedFields(t, "some-operator", "", "requests.cpu")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := conflictPod(tc.managed...)
			cr := newConflictRig(t, &pod, ConflictYield, ResizeModeInPlace, nil)
			r := cr.run(cpuMem("300m", "64Mi"))
			if r.ExternalConflict != 0 || cr.patches != 1 {
				t.Errorf("ExternalConflict=%d patches=%d, want 0/1", r.ExternalConflict, cr.patches)
			}
			if len(cr.fieldManager) == 1 && cr.fieldManager[0] != FieldManager {
				t.Errorf("/resize fieldManager = %q, want %q", cr.fieldManager[0], FieldManager)
			}
		})
	}
}

// TestResizeRunningPods_OverridePolicy: with --resize-on-conflict=override
// cpvpa re-applies every poll (the pre-detection behavior) but still counts
// the conflict and warns once.
func TestResizeRunningPods_OverridePolicy(t *testing.T) {
	warnings := countWarnings(t)
	pod := conflictPod(ownedFields(t, "vpa-updater", "resize", "requests.cpu"))
	cr := newConflictRig(t, &pod, ConflictOverride, ResizeModeInPlace, nil)
	for cycle := 0; cycle < 3; cycle++ {
		if r := cr.run(cpuMem("300m", "64Mi")); r.ExternalConflict != 1 {
			t.Errorf("cycle %d: ExternalConflict = %d, want 1", cycle, r.ExternalConflict)
		}
	}
	if cr.patches != 3 || *warnings != 1 {
		t.Errorf("patches=%d warnings=%d, want 3/1", cr.patches, *warnings)
	}
}

// TestResizeRunningPods_MutatedOnAdmission: the API server accepts the PATCH
// but returns other values (a webhook changed them). The result is owned by
// cpvpa, so only the response reveals it. cpvpa doesn't re-send until the
// desired values change — in both policies, since overriding can't win.
func TestResizeRunningPods_MutatedOnAdmission(t *testing.T) {
	for _, policy := range []ConflictPolicy{ConflictYield, ConflictOverride} {
		t.Run(string(policy), func(t *testing.T) {
			warnings := countWarnings(t)
			pod := conflictPod()
			clamp := func([]byte) v1.Pod { // webhook clamps cpu to 250m
				out := *pod.DeepCopy()
				out.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("250m")
				return out
			}
			cr := newConflictRig(t, &pod, policy, ResizeModeInPlaceOrRecreate, clamp)
			cr.rig.pastGrace("pod-a")

			if r := cr.run(cpuMem("300m", "64Mi")); r.Applied != 1 || r.ExternalConflict != 1 {
				t.Errorf("first poll: Applied=%d ExternalConflict=%d, want 1/1", r.Applied, r.ExternalConflict)
			}
			cr.run(cpuMem("300m", "64Mi"))
			cr.run(cpuMem("300m", "64Mi"))
			if cr.patches != 1 || cr.disruptions != 0 {
				t.Errorf("patches=%d disruptions=%d over 3 polls, want 1/0", cr.patches, cr.disruptions)
			}
			if *warnings != 1 {
				t.Errorf("warnings = %d, want 1", *warnings)
			}
			cr.run(cpuMem("350m", "64Mi"))
			if cr.patches != 2 {
				t.Errorf("patches after the desired change = %d, want 2", cr.patches)
			}
		})
	}
}

// TestResizeRunningPods_FallbackSkipsOldSizeRecreation: when the controller
// would recreate a pod at the old size (paused Deployment, partitioned
// StatefulSet), the fallback neither disrupts it nor patches the template,
// counts it, and warns once.
func TestResizeRunningPods_FallbackSkipsOldSizeRecreation(t *testing.T) {
	warnings := countWarnings(t)
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), cpuReq("200m"))
	pod.Spec.NodeName = "node-1"
	old := cpuReq("100m")
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &old)}
	var patches, disruptions, templatePatches int
	server := recordingPodServer(&pod, &patches, &disruptions)
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")
	for _, selfHeals := range []bool{false, true} {
		target := &fakeResizeTarget{
			selector: rig.selector, namespace: "test", clientset: rig.client,
			selfHeals:    func(context.Context) bool { return selfHeals },
			patcher:      func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
			recreatesOld: true,
		}
		r := &podResizer{
			resizeMode:     ResizeModeInPlaceOrRecreate,
			fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
			clock:          clock.RealClock{}, clientset: rig.client, tracker: rig.tracker,
		}
		for cycle := 0; cycle < 2; cycle++ {
			result, err := r.resizeRunningPods(context.Background(), target, map[string]v1.ResourceRequirements{"main": cpuReq("200m")})
			if err != nil {
				t.Fatal(err)
			}
			if result.FallbackSkippedOldSize != 1 {
				t.Errorf("selfHeals=%v cycle %d: FallbackSkippedOldSize = %d, want 1", selfHeals, cycle, result.FallbackSkippedOldSize)
			}
		}
	}
	if disruptions != 0 || templatePatches != 0 {
		t.Errorf("disruptions=%d templatePatches=%d, want 0/0", disruptions, templatePatches)
	}
	if *warnings != 1 {
		t.Errorf("warnings = %d, want 1", *warnings)
	}
}

// TestPrecheckResize_QoSCountsInitContainers: the QoS class includes init
// containers. An init container without resources makes the pod Burstable
// whatever its main container does, so a resize from req==lim to req<lim is
// Burstable→Burstable and must not be rejected as a QoS change; without the
// init container it is Guaranteed→Burstable and must be.
func TestPrecheckResize_QoSCountsInitContainers(t *testing.T) {
	guaranteed := v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("64Mi")},
		Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("64Mi")},
	}
	desired := map[string]v1.ResourceRequirements{"main": cpuReq("50m")} // cpu request below its limit
	running := func(p *v1.Pod) {
		st := guaranteed
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &st)}
	}

	withInit := makePod("pod-a", v1.PodRunning, nil, guaranteed)
	withInit.Spec.InitContainers = []v1.Container{{Name: "init"}}
	running(&withInit)
	if reason, rejected := precheckResize(&withInit, desired); rejected {
		t.Errorf("pod with a resource-less init container: rejected as %q, want accepted (Burstable→Burstable)", reason)
	}
	withInit.Status.QOSClass = v1.PodQOSBurstable // as the API server records it
	if reason, rejected := precheckResize(&withInit, desired); rejected {
		t.Errorf("with status.qosClass=Burstable: rejected as %q, want accepted", reason)
	}

	plain := makePod("pod-b", v1.PodRunning, nil, guaranteed)
	running(&plain)
	if reason, rejected := precheckResize(&plain, desired); !rejected || reason != rejectQoSChange {
		t.Errorf("Guaranteed pod without init containers: (%q, %v), want (%q, true)", reason, rejected, rejectQoSChange)
	}
}

// TestResizeRunningPods_TakeBackSurvivesFailedPatch: the one-time take-back
// after a desired change must not be lost when its PATCH fails (here 409):
// cpvpa retries on the next poll instead of yielding again under the new
// desired values.
func TestResizeRunningPods_TakeBackSurvivesFailedPatch(t *testing.T) {
	pod := conflictPod(ownedFields(t, "vpa-updater", "resize", "requests.cpu"))
	cr := newConflictRig(t, &pod, ConflictYield, ResizeModeInPlace, nil)

	cr.run(cpuMem("300m", "64Mi")) // yield
	cr.failPatches = 1
	if r := cr.run(cpuMem("400m", "64Mi")); r.Transient != 1 { // take-back PATCH fails
		t.Fatalf("Transient = %d, want 1", r.Transient)
	}
	if r := cr.run(cpuMem("400m", "64Mi")); r.Applied != 1 { // retried, succeeds
		t.Errorf("retry: Applied = %d, want 1 (take-back must survive a failed PATCH)", r.Applied)
	}
	cr.run(cpuMem("400m", "64Mi")) // vpa-updater still owns it: yield again
	if cr.patches != 2 {
		t.Errorf("patches = %d, want 2 (failed + retried take-back, then yield)", cr.patches)
	}
}

// TestRequestAboveLimit covers the one request<=limit check used for the
// computed config values, the template, and the pod: desired is merged over
// current for requests and limits alike.
func TestRequestAboveLimit(t *testing.T) {
	rr := func(req, lim string) v1.ResourceRequirements {
		r := v1.ResourceRequirements{Requests: v1.ResourceList{}, Limits: v1.ResourceList{}}
		if req != "" {
			r.Requests[v1.ResourceCPU] = resource.MustParse(req)
		}
		if lim != "" {
			r.Limits[v1.ResourceCPU] = resource.MustParse(lim)
		}
		return r
	}
	m := func(r v1.ResourceRequirements) map[string]v1.ResourceRequirements {
		return map[string]v1.ResourceRequirements{"a": r}
	}
	for _, tc := range []struct {
		name             string
		current, desired map[string]v1.ResourceRequirements
		wantBad          bool
	}{
		{"desired alone below", nil, m(rr("100m", "200m")), false},
		{"desired alone equal", nil, m(rr("200m", "200m")), false},
		{"desired alone, no limit", nil, m(rr("5", "")), false},
		{"desired alone above", nil, map[string]v1.ResourceRequirements{"a": rr("100m", "200m"), "b": rr("300m", "200m")}, true},
		{"desired request above current limit", m(rr("100m", "200m")), m(rr("300m", "")), true},
		{"desired limit raises current limit", m(rr("100m", "200m")), m(rr("300m", "400m")), false},
		// The case the earlier template check missed: only the limit is
		// managed, and it drops below the current (fixed) request.
		{"desired limit below current request", m(rr("500m", "1")), m(rr("", "200m")), true},
		{"unmanaged container ignored", map[string]v1.ResourceRequirements{"x": rr("5", "1")}, m(rr("100m", "200m")), false},
	} {
		if got := RequestAboveLimit(tc.current, tc.desired); (got != "") != tc.wantBad {
			t.Errorf("%s: got %q, want violation=%v", tc.name, got, tc.wantBad)
		}
	}
}

// serveNodeFit answers the fallback's fit check for node-bound targets: a GET
// of any node (with the given allocatable) and the node-wide pod LIST
// (returning others). It reports whether it handled the request.
func serveNodeFit(w http.ResponseWriter, req *http.Request, cpu, mem string, others []v1.Pod) bool {
	switch {
	case req.Method == "GET" && strings.HasPrefix(req.URL.Path, "/api/v1/nodes/"):
		node := v1.Node{
			TypeMeta:   metav1.TypeMeta{Kind: "Node", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: strings.TrimPrefix(req.URL.Path, "/api/v1/nodes/")},
			Status: v1.NodeStatus{Allocatable: v1.ResourceList{
				v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(mem),
			}},
		}
		b, _ := json.Marshal(&node)
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
		return true
	case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
		w.Header().Set("Content-Type", "application/json")
		w.Write(podListResponse(others))
		return true
	}
	return false
}

// fitRig serves one listed pod plus the fit-check endpoints, counting node
// GETs, template patches and disruptions.
type fitRig struct {
	rig                                    *resizeRig
	nodeGets, disruptions, templatePatches int
}

func newFitRig(t *testing.T, pod *v1.Pod, cpu, mem string, others []v1.Pod, nodeAPIBroken bool) *fitRig {
	t.Helper()
	fr := &fitRig{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{*pod}))
		case req.Method == "DELETE", req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			fr.disruptions++
			w.WriteHeader(http.StatusCreated)
		case strings.HasPrefix(req.URL.Path, "/api/v1/nodes/"):
			fr.nodeGets++
			if nodeAPIBroken {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			serveNodeFit(w, req, cpu, mem, others)
		default:
			if !serveNodeFit(w, req, cpu, mem, others) {
				w.WriteHeader(http.StatusNotFound)
			}
		}
	}))
	t.Cleanup(server.Close)
	fr.rig = newResizeRig(t, server)
	fr.rig.pastGrace(string(pod.UID))
	return fr
}

func (fr *fitRig) run(t *testing.T, selfHeals bool, desired map[string]v1.ResourceRequirements) resizeResult {
	t.Helper()
	target := &fakeResizeTarget{
		selector: fr.rig.selector, namespace: "test", clientset: fr.rig.client,
		selfHeals: func(context.Context) bool { return selfHeals },
		patcher:   func(map[string]v1.ResourceRequirements) error { fr.templatePatches++; return nil },
		nodeBound: true,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{}, clientset: fr.rig.client, tracker: fr.rig.tracker,
	}
	result, err := r.resizeRunningPods(context.Background(), target, desired)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// unsupportedDSPod is a DaemonSet pod on a node without in-place support
// (running container, nil status.resources) at cpu=100m, memory=64Mi.
func unsupportedDSPod() v1.Pod {
	res := v1.ResourceRequirements{Requests: v1.ResourceList{
		v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("64Mi"),
	}}
	p := makePod("ds-a", v1.PodRunning, nil, res)
	p.Spec.NodeName = "small-node"
	p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
	return p
}

// TestResizeRunningPods_NodeBoundReplacementMustFit covers a DaemonSet pod
// that can't resize in place (node without support). Recreating it is the
// only way to converge, but only if the replacement fits its node; else the
// node would lose its agent to a Pending twin.
func TestResizeRunningPods_NodeBoundReplacementMustFit(t *testing.T) {
	otherPod := func(cpu string) v1.Pod {
		p := makePod("other", v1.PodRunning, nil, cpuReq(cpu))
		p.Namespace = "kube-system"
		p.UID = "other"
		return p
	}
	for _, tc := range []struct {
		name        string
		cpu         string
		others      []v1.Pod
		desiredCPU  string
		wantEvicted bool
	}{
		{"fits", "4", nil, "500m", true},
		{"above allocatable", "1", nil, "2", false},
		{"other pods fill the node", "1", []v1.Pod{otherPod("900m")}, "200m", false},
		{"other pods leave room", "1", []v1.Pod{otherPod("500m")}, "200m", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			warnings := countWarnings(t)
			pod := unsupportedDSPod()
			others := append([]v1.Pod{pod}, tc.others...) // the pod itself must not count
			fr := newFitRig(t, &pod, tc.cpu, "8Gi", others, false)
			desired := cpuMem(tc.desiredCPU, "64Mi")

			r := fr.run(t, false, desired)
			if got := fr.disruptions == 1; got != tc.wantEvicted {
				t.Fatalf("evicted=%v (FallbackSkippedNodeBound=%d), want %v", got, r.FallbackSkippedNodeBound, tc.wantEvicted)
			}
			if tc.wantEvicted {
				return
			}
			fr.run(t, false, desired)
			fr.run(t, false, desired)
			if fr.disruptions != 0 || fr.nodeGets != 1 {
				t.Errorf("over 3 polls: disruptions=%d node GETs=%d, want 0/1 (no-fit cached)", fr.disruptions, fr.nodeGets)
			}
			// one rejection warning (node without support) + one fit warning
			if *warnings != 2 {
				t.Errorf("warnings = %d, want 2", *warnings)
			}
		})
	}
}

// TestResizeRunningPods_NodeBoundFitCheckFailsSafe: if the fit check can't
// run (API error), the pod is not disrupted.
func TestResizeRunningPods_NodeBoundFitCheckFailsSafe(t *testing.T) {
	pod := unsupportedDSPod()
	fr := newFitRig(t, &pod, "4", "8Gi", nil, true)
	if r := fr.run(t, false, cpuMem("200m", "64Mi")); fr.disruptions != 0 || r.FallbackSkippedNodeBound != 1 {
		t.Errorf("disruptions=%d FallbackSkippedNodeBound=%d, want 0/1", fr.disruptions, r.FallbackSkippedNodeBound)
	}
}

// TestResizeRunningPods_NodeBoundRolloutBlockedByUnfitPod: on a self-healing
// node-bound target (RollingUpdate DaemonSet) the fallback's template patch
// replaces every pod, so it must not happen while another pod of the target
// is reported Infeasible — even if this pod's own replacement would fit.
func TestResizeRunningPods_NodeBoundRolloutBlockedByUnfitPod(t *testing.T) {
	pod := unsupportedDSPod()
	infeasible := makePod("ds-b", v1.PodRunning, infeasibleConds(), cpuReq("200m"))
	infeasible.Spec.NodeName = "tiny-node"
	st := cpuReq("100m")
	infeasible.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &st)}

	templatePatches := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods" {
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod, infeasible}))
			return
		}
		if !serveNodeFit(w, req, "4", "8Gi", nil) {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("ds-a")
	target := &fakeResizeTarget{
		selector: rig.selector, namespace: "test", clientset: rig.client,
		selfHeals: func(context.Context) bool { return true },
		patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
		nodeBound: true,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{}, clientset: rig.client, tracker: rig.tracker,
	}
	result, err := r.resizeRunningPods(context.Background(), target, cpuMem("200m", "64Mi"))
	if err != nil {
		t.Fatal(err)
	}
	if templatePatches != 0 {
		t.Errorf("template patches = %d, want 0 (the rollout would replace the Infeasible pod too)", templatePatches)
	}
	if result.FallbackSkippedNodeBound != 1 {
		t.Errorf("FallbackSkippedNodeBound = %d, want 1", result.FallbackSkippedNodeBound)
	}
}

func TestPodRequests(t *testing.T) {
	always := v1.ContainerRestartPolicyAlways
	spec := &v1.PodSpec{
		InitContainers: []v1.Container{
			{Name: "sidecar", RestartPolicy: &always, Resources: cpuReq("100m")},
			{Name: "big-init", Resources: cpuReq("2")},
		},
		Overhead: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10m")},
	}
	// app 300m + sidecar 100m = 400m; init peak = sidecar 100m + 2 = 2.1;
	// max = 2.1, + overhead 10m = 2.11
	got := podRequests(spec, []v1.Container{{Name: "main", Resources: cpuReq("300m")}})
	if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("2110m")) != 0 {
		t.Errorf("cpu = %s, want 2110m", cpu.String())
	}
	spec.InitContainers = spec.InitContainers[:1] // sidecar only: 400m + 10m
	got = podRequests(spec, []v1.Container{{Name: "main", Resources: cpuReq("300m")}})
	if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("410m")) != 0 {
		t.Errorf("cpu without big init = %s, want 410m", cpu.String())
	}
}

// TestResizeRunningPods_RejectionWarnsAgainForNewDesired: a desired-dependent
// rejection (request above limit) warns again when it recurs under new
// desired values, not on every poll for the same ones.
func TestResizeRunningPods_RejectionWarnsAgainForNewDesired(t *testing.T) {
	warnings := countWarnings(t)
	res := cpuReq("100m")
	res.Limits = v1.ResourceList{v1.ResourceCPU: resource.MustParse("500m")}
	pod := makePod("pod-a", v1.PodRunning, nil, res)
	pod.Spec.NodeName = "node-1"
	st := res
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &st)}
	var patches, disruptions int
	server := recordingPodServer(&pod, &patches, &disruptions)
	defer server.Close()
	rig := newResizeRig(t, server)

	for _, cpu := range []string{"600m", "600m", "700m", "700m"} {
		rig.run(map[string]v1.ResourceRequirements{"main": cpuReq(cpu)}, ResizeModeInPlace, stdFallback, false)
	}
	if *warnings != 2 || patches != 0 {
		t.Errorf("warnings=%d patches=%d, want 2/0 (once per distinct desired value)", *warnings, patches)
	}
}

// TestResizeRunningPods_UnschedulablePodSurfaced: a pod the scheduler can't
// place is counted and warned about once, not counted as AlreadyOK, and
// still patched if it needs a resize.
func TestResizeRunningPods_UnschedulablePodSurfaced(t *testing.T) {
	unschedulable := []v1.PodCondition{{
		Type: v1.PodScheduled, Status: v1.ConditionFalse, Reason: v1.PodReasonUnschedulable,
		Message: "0/2 nodes are available: 2 Insufficient cpu.",
	}}
	for _, tc := range []struct {
		name        string
		spec        string
		wantPatches int
	}{{"already at desired", "200m", 0}, {"needs a resize", "300m", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var logged []string
			orig := logWarningf
			logWarningf = func(format string, args ...interface{}) { logged = append(logged, fmt.Sprintf(format, args...)) }
			t.Cleanup(func() { logWarningf = orig })

			pod := makePod("pod-a", v1.PodPending, unschedulable, cpuReq(tc.spec))
			var patches, disruptions int
			server := recordingPodServer(&pod, &patches, &disruptions)
			defer server.Close()
			rig := newResizeRig(t, server)
			for cycle := 0; cycle < 3; cycle++ {
				r := rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlace, stdFallback, false)
				if r.Unschedulable != 1 || r.AlreadyOK != 0 {
					t.Errorf("cycle %d: Unschedulable=%d AlreadyOK=%d, want 1/0", cycle, r.Unschedulable, r.AlreadyOK)
				}
			}
			if len(logged) != 1 || !strings.Contains(logged[0], "Insufficient cpu") {
				t.Errorf("warnings = %q, want one with the scheduler's message", logged)
			}
			// The listed pod never changes, so a pod that needs a resize is
			// patched on every poll.
			if patches != tc.wantPatches*3 {
				t.Errorf("patches = %d, want %d", patches, tc.wantPatches*3)
			}
		})
	}
}

// TestResizeRunningPods_SidecarConditionIgnored verifies that a pod-wide
// PodResizePending/PodResizeInProgress condition does not trigger fallback when
// every container cpvpa manages is already actuated at the desired resources
// (the condition belongs to an unmanaged sidecar).
func TestResizeRunningPods_SidecarConditionIgnored(t *testing.T) {
	mainRes := cpuReq("100m")
	for _, tc := range []struct {
		name  string
		conds []v1.PodCondition
	}{
		{"deferred", deferredConds()},
		{"infeasible", infeasibleConds()},
		{"in-progress", inProgressConds()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := makePod("pod-a", v1.PodRunning, tc.conds, mainRes)
			pod.Spec.NodeName = "node-1"
			pod.Spec.Containers = append(pod.Spec.Containers, v1.Container{Name: "sidecar", Resources: cpuReq("3")})
			sidecarActual := cpuReq("1")
			pod.Status.ContainerStatuses = []v1.ContainerStatus{
				runningStatus("main", &mainRes),
				runningStatus("sidecar", &sidecarActual),
			}

			var patches, disruptions int
			server := recordingPodServer(&pod, &patches, &disruptions)
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionDelete}

			res := rig.run(map[string]v1.ResourceRequirements{"main": mainRes}, ResizeModeInPlaceOrRecreate, fallback, false)
			if res.AlreadyOK != 1 || res.Evicted != 0 || disruptions != 0 {
				t.Errorf("AlreadyOK=%d Evicted=%d disruptions=%d, want 1/0/0 (sidecar condition must not disrupt)", res.AlreadyOK, res.Evicted, disruptions)
			}
		})
	}
}

// TestResizeRunningPods_StaleConditionGenerationIgnored verifies that
// PodResizePending/InProgress conditions carrying an ObservedGeneration older
// than pod.Generation are ignored rather than driving fallback.
func TestResizeRunningPods_StaleConditionGenerationIgnored(t *testing.T) {
	desired := cpuReq("200m")
	oldRes := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, []v1.PodCondition{{
		Type:               v1.PodResizePending,
		Status:             v1.ConditionTrue,
		Reason:             v1.PodReasonDeferred,
		ObservedGeneration: 7,
	}}, desired)
	pod.Generation = 8
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	if got := classifyResize(&pod); got != resizeStatusOK {
		t.Errorf("classifyResize(stale gen 7 < pod gen 8) = %v, want OK", got)
	}

	// Once kubelet observes generation 8, the condition applies normally.
	pod.Status.Conditions[0].ObservedGeneration = 8
	if got := classifyResize(&pod); got != resizeStatusDeferred {
		t.Errorf("classifyResize(gen 8 == pod gen 8) = %v, want Deferred", got)
	}
}

// TestResizeRunningPods_RestartContainerPacedAcrossReplicas verifies that when
// a container declares resizePolicy=RestartContainer on a changed resource,
// cpvpa patches at most one replica at a time on multi-replica workloads and
// waits until the first replica finishes restarting and is Ready + actuated
// before patching the second. Non-restarting resource changes are not delayed.
func TestResizeRunningPods_RestartContainerPacedAcrossReplicas(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	newCPUOnly := reqs(t, "200m", "128Mi")

	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	notReadyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}
	memRestartPolicy := []v1.ContainerResizePolicy{
		{ResourceName: v1.ResourceCPU, RestartPolicy: v1.NotRequired},
		{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer},
	}

	makeReadyPod := func(name string) v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestartPolicy
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}

	pods := []v1.Pod{makeReadyPod("pod-1"), makeReadyPod("pod-2")}
	var patched []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse(pods))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
			patched = append(patched, name)
			for i := range pods {
				if pods[i].Name == name {
					// Simulate API server accepting the spec update; status stays old until kubelet acts.
					var p struct {
						Spec struct {
							Containers []struct {
								Name      string                  `json:"name"`
								Resources v1.ResourceRequirements `json:"resources"`
							} `json:"containers"`
						} `json:"spec"`
					}
					_ = json.NewDecoder(req.Body).Decode(&p)
					if len(p.Spec.Containers) > 0 {
						pods[i].Spec.Containers[0].Resources = p.Spec.Containers[0].Resources
					}
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&pods[i]))
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		replicas:  2,
	}
	resizer := &podResizer{
		resizeMode: ResizeModeInPlace,
		clock:      clock.RealClock{},
		clientset:  rig.client,
		tracker:    rig.tracker,
	}

	// Cycle 1: memory changes (RestartContainer) -> only pod-1 is patched.
	_, err := resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem})
	if err != nil {
		t.Fatalf("cycle 1: %v", err)
	}
	if len(patched) != 1 || patched[0] != "pod-1" {
		t.Fatalf("cycle 1 patched = %v, want [pod-1]", patched)
	}

	// Cycle 2: pod-1 is still Ready with old status (actuationMismatch) -> pod-2 must wait.
	_, _ = resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem})
	if len(patched) != 1 {
		t.Fatalf("cycle 2 (pod-1 not yet actuated): patched = %v, want still [pod-1]", patched)
	}

	// Cycle 3: pod-1 is restarting (NotReady) -> pod-2 must wait.
	pods[0].Status.Conditions = []v1.PodCondition{notReadyCond}
	_, _ = resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem})
	if len(patched) != 1 {
		t.Fatalf("cycle 3 (pod-1 NotReady): patched = %v, want still [pod-1]", patched)
	}

	// Cycle 4: pod-1 is Ready again and actuated at newMem -> pod-2 is now patched.
	pods[0].Status.Conditions = []v1.PodCondition{readyCond}
	pods[0].Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &newMem)}
	_, _ = resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem})
	if len(patched) != 2 || patched[1] != "pod-2" {
		t.Fatalf("cycle 4 (pod-1 recovered): patched = %v, want [pod-1 pod-2]", patched)
	}

	// CPU-only change under memory RestartContainer policy: not restarting, both patched in 1 cycle.
	pods = []v1.Pod{makeReadyPod("pod-a"), makeReadyPod("pod-b")}
	patched = nil
	_, err = resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newCPUOnly})
	if err != nil {
		t.Fatalf("cpu-only cycle: %v", err)
	}
	if len(patched) != 2 {
		t.Errorf("cpu-only change patched %d pods, want 2 (CPU policy is NotRequired)", len(patched))
	}

	// If pod-1's restart-required resize is Infeasible (kubelet refused it and
	// will not spontaneously restart it) while pod-1 remains Ready, pod-2 on a
	// roomier node must still be allowed to resize.
	pod1Infeasible := makeReadyPod("pod-inf-1")
	pod1Infeasible.Spec.Containers[0].Resources = newMem
	pod1Infeasible.Status.Conditions = append([]v1.PodCondition{readyCond}, infeasibleConds()...)
	pod2Roomy := makeReadyPod("pod-inf-2")
	pods = []v1.Pod{pod1Infeasible, pod2Roomy}
	patched = nil
	_, err = resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem})
	if err != nil {
		t.Fatalf("infeasible sibling cycle: %v", err)
	}
	if len(patched) != 1 || patched[0] != "pod-inf-2" {
		t.Errorf("infeasible sibling cycle patched = %v, want [pod-inf-2]", patched)
	}
}

// TestResizeRunningPods_TargetedEvictionWhenTemplateMatches verifies 1.1:
// when a self-healing Deployment's template and the stuck pod's own ReplicaSet
// already carry the desired size (e.g. after scaling up in-place and back down
// to base), cpvpa evicts only the stuck pod via EvictV1 (with UID/RV
// preconditions) instead of wedging in RecreateStuck or patching the template.
func TestResizeRunningPods_TargetedEvictionWhenTemplateMatches(t *testing.T) {
	desired := reqs(t, "250m", "128Mi")
	oldActual := reqs(t, "1", "1Gi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}

	podA := makePod("pod-a", v1.PodRunning, []v1.PodCondition{readyCond}, desired)
	podA.ResourceVersion = "101"
	podA.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &desired)}

	podB := makePod("pod-b", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
	podB.ResourceVersion = "202"
	podB.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldActual)}

	var evicted []string
	var gotEviction policyv1.Eviction
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA, podB}))
		case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/eviction")
			evicted = append(evicted, name)
			_ = json.NewDecoder(req.Body).Decode(&gotEviction)
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("pod-b")
	templatePatches := 0
	fake := &fakeResizeTarget{
		selector:               rig.selector,
		namespace:              "test",
		clientset:              rig.client,
		selfHeals:              func(ctx context.Context) bool { return true },
		patcher:                func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
		templateAlreadyCurrent: true,
		podRecreatesAtDesired:  true,
		replicas:               2,
	}
	resizer := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}

	result, err := resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if templatePatches != 0 {
		t.Errorf("templatePatches = %d, want 0", templatePatches)
	}
	if result.Evicted != 1 || len(evicted) != 1 || evicted[0] != "pod-b" {
		t.Fatalf("Evicted=%d evicted=%v, want 1/[pod-b]", result.Evicted, evicted)
	}
	if gotEviction.DeleteOptions == nil || gotEviction.DeleteOptions.Preconditions == nil {
		t.Fatalf("eviction missing DeleteOptions.Preconditions: %+v", gotEviction.DeleteOptions)
	}
	if p := gotEviction.DeleteOptions.Preconditions; p.UID == nil || *p.UID != "pod-b" || p.ResourceVersion == nil || *p.ResourceVersion != "202" {
		t.Errorf("eviction preconditions = %+v, want UID=pod-b RV=202", p)
	}
}

// TestResizeRunningPods_ConflictBlocksRollout verifies 2.6: when a sibling pod
// is yielded to another resizer (e.g. VPA), a workload-wide template rollout
// is skipped regardless of pod list order so the yielded pod is not replaced.
func TestResizeRunningPods_ConflictBlocksRollout(t *testing.T) {
	desired := cpuReq("200m")
	vpaCPU := cpuReq("300m")
	oldActual := cpuReq("100m")

	makeYielded := func() v1.Pod {
		p := makePod("pod-vpa", v1.PodRunning, nil, vpaCPU)
		p.Spec.NodeName = "node-1"
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &vpaCPU)}
		p.ManagedFields = []metav1.ManagedFieldsEntry{{
			Manager:     "vpa-updater",
			Subresource: "resize",
			FieldsV1:    &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:containers":{"k:{\"name\":\"main\"}":{"f:resources":{"f:requests":{"f:cpu":{}}}}}}}`)},
		}}
		return p
	}
	makeStuck := func() v1.Pod {
		p := makePod("pod-stuck", v1.PodRunning, infeasibleConds(), desired)
		p.Spec.NodeName = "node-2"
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldActual)}
		return p
	}

	for _, tc := range []struct {
		name string
		pods []v1.Pod
	}{
		{"yielded first", []v1.Pod{makeYielded(), makeStuck()}},
		{"stuck first", []v1.Pod{makeStuck(), makeYielded()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newPodListServer(tc.pods)
			defer server.Close()
			rig := newResizeRig(t, server)
			rig.pastGrace("pod-stuck")

			templatePatches := 0
			fake := &fakeResizeTarget{
				selector:  rig.selector,
				namespace: "test",
				clientset: rig.client,
				selfHeals: func(ctx context.Context) bool { return true },
				patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
			}
			resizer := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
				onConflict:     ConflictYield,
			}

			res, err := resizer.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if templatePatches != 0 || res.RecreateTriggered != 0 {
				t.Errorf("templatePatches=%d RecreateTriggered=%d, want 0/0 (yielded sibling must block rollout)", templatePatches, res.RecreateTriggered)
			}
			if res.ExternalConflict != 1 {
				t.Errorf("ExternalConflict = %d, want 1", res.ExternalConflict)
			}
		})
	}
}

// TestResizeRunningPods_DisruptionPreconditionConflict verifies 1.10: a 409
// Conflict from a failed UID/RV precondition on fallback eviction is counted as
// Transient (not Errors) and keeps the pod tracked for the next poll.
func TestResizeRunningPods_DisruptionPreconditionConflict(t *testing.T) {
	desired := cpuReq("200m")
	oldActual := cpuReq("100m")
	pod := makePod("pod-a", v1.PodRunning, infeasibleConds(), desired)
	pod.ResourceVersion = "42"
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldActual)}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
			st := metav1.Status{
				TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
				Status:   metav1.StatusFailure,
				Reason:   metav1.StatusReasonConflict,
				Code:     http.StatusConflict,
				Message:  "Precondition failed: UID mismatch",
			}
			b, _ := json.Marshal(st)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			w.Write(b)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")
	fallback := ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}
	res := rig.run(map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate, fallback, false)
	if res.Transient != 1 || res.Errors != 0 || res.Evicted != 0 {
		t.Errorf("Transient=%d Errors=%d Evicted=%d, want 1/0/0", res.Transient, res.Errors, res.Evicted)
	}
	if _, ok := rig.tracker.getNotResizedSince(types.UID("pod-a")); !ok {
		t.Errorf("tracker entry should be retained after precondition conflict")
	}
}

// TestResizeRunningPods_DisruptionMutuallyExclusive verifies Finding 1:
// restart-required /resize PATCHes, targeted evictions (even when
// MaxPodsPerCycle > 1), and workload-wide fallback rollouts share a single
// cycle disruption budget so at most one disruptive action fires per cycle.
func TestResizeRunningPods_DisruptionMutuallyExclusive(t *testing.T) {
	desired := reqs(t, "100m", "256Mi")
	oldRes := reqs(t, "100m", "128Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	makeStuckEvictable := func(name string) v1.Pod {
		p := makePod(name, v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}
	makeNeedsRestart := func(name string) v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
		p.Spec.NodeName = "node-2"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}

	// Subcase A: targeted eviction + restart-required resize in both orders.
	for _, tc := range []struct {
		name string
		pods []v1.Pod
	}{
		{"evict-first", []v1.Pod{makeStuckEvictable("pod-a"), makeNeedsRestart("pod-b")}},
		{"restart-first", []v1.Pod{makeNeedsRestart("pod-b"), makeStuckEvictable("pod-a")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ops []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					ops = append(ops, "evict:"+req.URL.Path)
					w.WriteHeader(http.StatusCreated)
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					ops = append(ops, "resize:"+req.URL.Path)
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&tc.pods[0]))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			fake := &fakeResizeTarget{
				selector:               rig.selector,
				namespace:              "test",
				clientset:              rig.client,
				selfHeals:              func(context.Context) bool { return true },
				templateAlreadyCurrent: true,
				podRecreatesAtDesired:  true,
				replicas:               2,
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(ops) != 1 {
				t.Errorf("disruptive ops = %v (len %d), want exactly 1", ops, len(ops))
			}
		})
	}

	// Subcase B: two targeted evictions with MaxPodsPerCycle=2 still cap at 1/cycle.
	t.Run("targeted-eviction-cap-ignores-max-pods-gt-1", func(t *testing.T) {
		pods := []v1.Pod{makeStuckEvictable("pod-a"), makeStuckEvictable("pod-b")}
		evictions := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
				w.Header().Set("Content-Type", "application/json")
				w.Write(podListResponse(pods))
			case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
				evictions++
				w.WriteHeader(http.StatusCreated)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer server.Close()

		rig := newResizeRig(t, server)
		rig.pastGrace("pod-a", "pod-b")
		fake := &fakeResizeTarget{
			selector:               rig.selector,
			namespace:              "test",
			clientset:              rig.client,
			selfHeals:              func(context.Context) bool { return true },
			templateAlreadyCurrent: true,
			podRecreatesAtDesired:  true,
			replicas:               2,
		}
		r := &podResizer{
			resizeMode:     ResizeModeInPlaceOrRecreate,
			fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 2, DisruptionMethod: FallbackDisruptionEviction},
			clock:          clock.RealClock{},
			clientset:      rig.client,
			tracker:        rig.tracker,
		}
		if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if evictions != 1 {
			t.Errorf("evictions = %d, want 1", evictions)
		}
	})

	// Subcase C: restart-required resize and workload-wide fallback rollout do not overlap.
	for _, tc := range []struct {
		name string
		pods []v1.Pod
	}{
		{"rollout-first", []v1.Pod{makeStuckEvictable("pod-a"), makeNeedsRestart("pod-b")}},
		{"restart-first", []v1.Pod{makeNeedsRestart("pod-b"), makeStuckEvictable("pod-a")}},
	} {
		t.Run("rollout-vs-restart/"+tc.name, func(t *testing.T) {
			resizeCalls := 0
			templatePatches := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					resizeCalls++
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&tc.pods[0]))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			fake := &fakeResizeTarget{
				selector:  rig.selector,
				namespace: "test",
				clientset: rig.client,
				selfHeals: func(context.Context) bool { return true },
				patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
				replicas:  2,
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if resizeCalls+templatePatches != 1 {
				t.Errorf("resizeCalls=%d templatePatches=%d, want total 1", resizeCalls, templatePatches)
			}
		})
	}
}

// TestResizeRunningPods_RestartPacingAcrossDesiredChanges verifies Finding 2:
// when desired changes (up, down, or CPU-only) while Pod A still has an
// unactuated restart-required spec (e.g. Deferred at 256Mi while actual is
// 128Mi), Pod B must NOT receive a restart-required PATCH in either list order.
func TestResizeRunningPods_RestartPacingAcrossDesiredChanges(t *testing.T) {
	actual128 := reqs(t, "100m", "128Mi")
	spec256 := reqs(t, "100m", "256Mi")
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}

	makePodA := func(conds ...v1.PodCondition) v1.Pod {
		p := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, conds...), spec256)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &actual128)}
		return p
	}
	makePodB := func() v1.Pod {
		p := makePod("pod-b", v1.PodRunning, []v1.PodCondition{readyCond}, actual128)
		p.Spec.NodeName = "node-2"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &actual128)}
		return p
	}

	for _, tc := range []struct {
		name    string
		podACnd []v1.PodCondition
		desired v1.ResourceRequirements
	}{
		{"desired increases while A Deferred", deferredConds(), reqs(t, "100m", "512Mi")},
		{"desired decreases while A InProgress", inProgressConds(), reqs(t, "100m", "192Mi")},
		{"desired CPU+memory change while A Deferred", deferredConds(), reqs(t, "200m", "512Mi")},
	} {
		for _, order := range []string{"B-first", "A-first"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				podA := makePodA(tc.podACnd...)
				podB := makePodB()
				pods := []v1.Pod{podB, podA}
				if order == "A-first" {
					pods = []v1.Pod{podA, podB}
				}
				var patched []string
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					switch {
					case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
						w.Header().Set("Content-Type", "application/json")
						w.Write(podListResponse(pods))
					case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
						name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
						patched = append(patched, name)
						w.Header().Set("Content-Type", "application/json")
						w.Write(podResponse(&podA))
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer server.Close()

				rig := newResizeRig(t, server)
				fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 2}
				r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
				if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": tc.desired}); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				for _, name := range patched {
					if name == "pod-b" {
						t.Errorf("pod-b was patched (%v) while pod-a still had unactuated memory spec", patched)
					}
				}
			})
		}
	}
}

// TestResizeRunningPods_UnscheduledPodsExemptFromRestartPacing verifies
// Finding 3: two unscheduled Pending pods with memory RestartContainer are
// patched to a smaller size without deadlocking on each other's readiness.
func TestResizeRunningPods_UnscheduledPodsExemptFromRestartPacing(t *testing.T) {
	big := reqs(t, "100m", "512Mi")
	small := reqs(t, "100m", "256Mi")
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}
	unsched := []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionFalse, Reason: v1.PodReasonUnschedulable, Message: "Insufficient memory"}}

	makePending := func(name string) v1.Pod {
		p := makePod(name, v1.PodPending, unsched, big)
		p.Spec.NodeName = "" // unbound
		p.Spec.Containers[0].ResizePolicy = memRestart
		return p
	}
	pods := []v1.Pod{makePending("pod-a"), makePending("pod-b")}
	var patched []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse(pods))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
			patched = append(patched, name)
			p := makePending(name)
			p.Spec.Containers[0].Resources = small
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&p))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 2}
	r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
	if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": small}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(patched) != 2 {
		t.Errorf("patched = %v (len %d), want both unscheduled pods patched", patched, len(patched))
	}
}

// TestResizeRunningPods_AmbiguousRestartPatchConsumesSlot verifies Finding 4:
// if a restart-required PATCH returns an ambiguous failure (e.g. HTTP 500),
// cpvpa keeps the disruption slot consumed for the cycle so the second replica
// is not also patched, while non-disruptive pods remain eligible.
func TestResizeRunningPods_AmbiguousRestartPatchConsumesSlot(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	makeReady := func(name string, withRestart bool) v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
		p.Spec.NodeName = "node-1"
		if withRestart {
			p.Spec.Containers[0].ResizePolicy = memRestart
		}
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}
	pods := []v1.Pod{makeReady("pod-a", true), makeReady("pod-b", true), makeReady("pod-c", false)}
	var patched []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse(pods))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
			patched = append(patched, name)
			if name == "pod-a" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			p := makeReady(name, false)
			p.Spec.Containers[0].Resources = newMem
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&p))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 3}
	r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
	if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// pod-a attempted (500), pod-b skipped (slot consumed), pod-c patched (non-restarting).
	if len(patched) != 2 || patched[0] != "pod-a" || patched[1] != "pod-c" {
		t.Errorf("patched = %v, want [pod-a pod-c]", patched)
	}
}

// TestResizeRunningPods_RollingDaemonSetFleetPreflight verifies Finding 5:
// before a RollingUpdate DaemonSet patches its template, every active owned
// pod's node must fit the replacement. An unfit unsupported node blocks the
// rollout regardless of pod order or which pod reached grace first.
func TestResizeRunningPods_RollingDaemonSetFleetPreflight(t *testing.T) {
	desired := cpuReq("2")
	cur := cpuReq("100m")
	makeUnsupported := func(name, node string) v1.Pod {
		p := makePod(name, v1.PodRunning, nil, cur)
		p.Spec.NodeName = node
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
		return p
	}

	for _, tc := range []struct {
		name      string
		pods      []v1.Pod
		nodeBCPU  string
		nodeBErr  bool
		wantPatch int
	}{
		{"fit-first, sibling unfit", []v1.Pod{makeUnsupported("ds-a", "node-a"), makeUnsupported("ds-b", "node-b")}, "1", false, 0},
		{"unfit-first", []v1.Pod{makeUnsupported("ds-b", "node-b"), makeUnsupported("ds-a", "node-a")}, "1", false, 0},
		{"node-b lookup error", []v1.Pod{makeUnsupported("ds-a", "node-a"), makeUnsupported("ds-b", "node-b")}, "4", true, 0},
		{"all nodes fit", []v1.Pod{makeUnsupported("ds-a", "node-a"), makeUnsupported("ds-b", "node-b")}, "4", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes":
					if tc.nodeBErr {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					nodes := v1.NodeList{
						TypeMeta: metav1.TypeMeta{Kind: "NodeList", APIVersion: "v1"},
						Items: []v1.Node{
							{
								ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
								Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi")}},
							},
							{
								ObjectMeta: metav1.ObjectMeta{Name: "node-b"},
								Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse(tc.nodeBCPU), v1.ResourceMemory: resource.MustParse("8Gi")}},
							},
						},
					}
					b, _ := json.Marshal(&nodes)
					w.Header().Set("Content-Type", "application/json")
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			// Only ds-a (the fitting node) has exceeded grace.
			rig.pastGrace("ds-a")
			patches := 0
			runNodeBound(t, rig, true, map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate,
				ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}, &patches)
			if patches != tc.wantPatch {
				t.Errorf("template patches = %d, want %d", patches, tc.wantPatch)
			}
		})
	}
}

// TestResizeRunningPods_DaemonSetFitAccountsForAllocatedAndActual verifies
// Finding 6: peer pods undergoing an incomplete downsize count the maximum of
// spec, allocatedResources, and status.resources.requests (plus pod-level
// requests), and missing node allocatable fails closed.
func TestResizeRunningPods_DaemonSetFitAccountsForAllocatedAndActual(t *testing.T) {
	desired := cpuReq("2")
	cur := cpuReq("100m")
	dsPod := makePod("ds-a", v1.PodRunning, nil, cur)
	dsPod.Spec.NodeName = "node-1"
	dsPod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}

	peerPendingDownsize := func(allocCPU, actualCPU string) v1.Pod {
		p := makePod("peer", v1.PodRunning, nil, cpuReq("1"))
		p.Spec.NodeName = "node-1"
		actual := cpuReq(actualCPU)
		p.Status.ContainerStatuses = []v1.ContainerStatus{{
			Name:               "main",
			State:              v1.ContainerState{Running: &v1.ContainerStateRunning{}},
			AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse(allocCPU)},
			Resources:          &actual,
		}}
		return p
	}
	peerPodLevel := func() v1.Pod {
		p := makePod("peer-podlevel", v1.PodRunning, nil, cpuReq("500m"))
		p.Spec.NodeName = "node-1"
		p.Spec.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")}}
		return p
	}

	for _, tc := range []struct {
		name        string
		others      []v1.Pod
		omitCPUAllc bool
		wantEvicted int
	}{
		{"actual 3 > spec 1 blocks fit", []v1.Pod{peerPendingDownsize("1", "3")}, false, 0},
		{"allocated 3 > spec 1 blocks fit", []v1.Pod{peerPendingDownsize("3", "1")}, false, 0},
		{"pod-level request 3 blocks fit", []v1.Pod{peerPodLevel()}, false, 0},
		{"missing allocatable cpu fails closed", nil, true, 0},
		{"after downsize completes fits", []v1.Pod{peerPendingDownsize("1", "1")}, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evicted := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse([]v1.Pod{dsPod}))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes/node-1":
					alloc := v1.ResourceList{v1.ResourceMemory: resource.MustParse("8Gi")}
					if !tc.omitCPUAllc {
						alloc[v1.ResourceCPU] = resource.MustParse("4")
					}
					b, _ := json.Marshal(&v1.Node{
						TypeMeta:   metav1.TypeMeta{Kind: "Node", APIVersion: "v1"},
						ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
						Status:     v1.NodeStatus{Allocatable: alloc},
					})
					w.Header().Set("Content-Type", "application/json")
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.others))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					evicted++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("ds-a")
			patches := 0
			runNodeBound(t, rig, false, map[string]v1.ResourceRequirements{"main": desired}, ResizeModeInPlaceOrRecreate,
				ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction}, &patches)
			if evicted != tc.wantEvicted {
				t.Errorf("evicted = %d, want %d", evicted, tc.wantEvicted)
			}
		})
	}
}

// TestBuildResizePatch_IncludesIdentityMetadata verifies Finding 7:
// /resize patches include observed UID and ResourceVersion when present, and
// a 422 metadata.uid immutability error is treated as Transient (not Rejected).
func TestBuildResizePatch_IncludesIdentityMetadata(t *testing.T) {
	pod := makePod("db-0", v1.PodRunning, nil, cpuReq("100m"))
	pod.UID = "uid-a"
	pod.ResourceVersion = "99"
	body, need := buildResizePatch(&pod, map[string]v1.ResourceRequirements{"main": cpuReq("200m")})
	if !need {
		t.Fatal("expected patch to be needed")
	}
	var parsed struct {
		Metadata struct {
			UID             string `json:"uid"`
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if parsed.Metadata.UID != "uid-a" || parsed.Metadata.ResourceVersion != "99" {
		t.Errorf("patch metadata = %+v, want uid=uid-a rv=99", parsed.Metadata)
	}

	// Simulate apiserver returning 422 Invalid for metadata.uid immutable (pod replaced).
	uidErrStatus, _ := json.Marshal(metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   metav1.StatusFailure,
		Reason:   metav1.StatusReasonInvalid,
		Code:     http.StatusUnprocessableEntity,
		Message:  `Pod "db-0" is invalid: metadata.uid: Invalid value: "uid-a": field is immutable`,
		Details:  &metav1.StatusDetails{Causes: []metav1.StatusCause{{Field: "metadata.uid", Message: "field is immutable"}}},
	})
	pod.Spec.NodeName = "node-1"
	cur := cpuReq("100m")
	pod.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &cur)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{pod}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnprocessableEntity)
			w.Write(uidErrStatus)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	res := rig.run(map[string]v1.ResourceRequirements{"main": cpuReq("200m")}, ResizeModeInPlaceOrRecreate, stdFallback, false)
	if res.Transient != 1 || res.Rejected != 0 {
		t.Errorf("Transient=%d Rejected=%d, want 1/0 (UID mismatch must be transient, not permanent rejection)", res.Transient, res.Rejected)
	}
}

// TestResizeRunningPods_SingletonSurgeRestartPacing verifies Finding 1:
// when a Deployment configured with replicas=1 temporarily has 2 live pods
// (e.g. RollingUpdate maxSurge or scale-down from 2 to 1), restart-required
// resizes are paced across both live pods rather than restarting both at once.
func TestResizeRunningPods_SingletonSurgeRestartPacing(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	notReadyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	makeSurgePod := func(name string, ready bool) v1.Pod {
		cond := readyCond
		if !ready {
			cond = notReadyCond
		}
		p := makePod(name, v1.PodRunning, []v1.PodCondition{cond}, oldRes)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}

	for _, tc := range []struct {
		name        string
		pods        []v1.Pod
		wantPatched int
	}{
		{"singleton surge: two Ready pods -> only one patched", []v1.Pod{makeSurgePod("old", true), makeSurgePod("surge", true)}, 1},
		{"singleton surge: one Ready + one unready -> Ready pod waits", []v1.Pod{makeSurgePod("old", true), makeSurgePod("surge", false)}, 1},
		{"genuine singleton: one pod -> patched normally", []v1.Pod{makeSurgePod("sole", true)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var patched []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
					patched = append(patched, name)
					p := makeSurgePod(name, true)
					p.Spec.Containers[0].Resources = newMem
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&p))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 1}
			r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(patched) != tc.wantPatched {
				t.Errorf("patched = %v (len %d), want %d", patched, len(patched), tc.wantPatched)
			}
			// In the 1 Ready + 1 unready surge case, only the unready surge pod may be patched (its sibling "old" is Ready).
			if tc.name == "singleton surge: one Ready + one unready -> Ready pod waits" && (len(patched) != 1 || patched[0] != "surge") {
				t.Errorf("patched = %v, want [surge] (old Ready pod must wait while surge is unready)", patched)
			}
		})
	}
}

// TestResizeRunningPods_RollingDaemonSetBatchedFleetScale verifies Finding 2:
// RollingUpdate DaemonSet fleet preflight batches node and pod LISTs using
// pagination so a 500-node fleet completes in a handful of API calls under
// client-go's default rate limiter, and aborts on unfit nodes or list errors.
func TestResizeRunningPods_RollingDaemonSetBatchedFleetScale(t *testing.T) {
	const numNodes = 500
	desired := cpuReq("2")
	cur := cpuReq("100m")

	buildFleet := func(lastNodeCPU string) ([]v1.Node, []v1.Pod) {
		nodes := make([]v1.Node, numNodes)
		pods := make([]v1.Pod, numNodes)
		for i := 0; i < numNodes; i++ {
			nodeName := fmt.Sprintf("node-%03d", i)
			cpu := "4"
			if i == numNodes-1 {
				cpu = lastNodeCPU
			}
			nodes[i] = v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: nodeName},
				Status: v1.NodeStatus{Allocatable: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse(cpu),
					v1.ResourceMemory: resource.MustParse("8Gi"),
				}},
			}
			p := makePod(fmt.Sprintf("ds-%03d", i), v1.PodRunning, nil, cur)
			p.Spec.NodeName = nodeName
			p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
			pods[i] = p
		}
		return nodes, pods
	}

	for _, tc := range []struct {
		name        string
		lastNodeCPU string
		failPage2   bool
		wantPatch   int
	}{
		{"500 nodes all fit (paginated)", "4", false, 1},
		{"unfit node at end of fleet blocks rollout", "1", false, 0},
		{"paginated pod list error aborts rollout", "4", true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, pods := buildFleet(tc.lastNodeCPU)
			apiCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				apiCalls++
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(pods))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes":
					// Serve in two pages of 250 to exercise pagination.
					var page []v1.Node
					var next string
					if req.URL.Query().Get("continue") == "" {
						page = nodes[:250]
						next = "p2"
					} else {
						page = nodes[250:]
					}
					b, _ := json.Marshal(&v1.NodeList{
						TypeMeta: metav1.TypeMeta{Kind: "NodeList", APIVersion: "v1"},
						ListMeta: metav1.ListMeta{Continue: next},
						Items:    page,
					})
					w.Header().Set("Content-Type", "application/json")
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					var page []v1.Pod
					var next string
					if req.URL.Query().Get("continue") == "" {
						page = pods[:250]
						next = "p2"
					} else {
						if tc.failPage2 {
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
						page = pods[250:]
					}
					b, _ := json.Marshal(&v1.PodList{
						TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"},
						ListMeta: metav1.ListMeta{Continue: next},
						Items:    page,
					})
					w.Header().Set("Content-Type", "application/json")
					w.Write(b)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			// Use default client-go rate limits (QPS=5, Burst=10) with a tight deadline.
			cfg := &restclient.Config{Host: server.URL}
			client := clientset.NewForConfigOrDie(cfg)
			rig := &resizeRig{t: t, client: client, selector: labels.SelectorFromSet(labels.Set{"app": "test"}), tracker: newResizeTracker()}
			rig.pastGrace("ds-000")

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			patches := 0
			fake := &fakeResizeTarget{
				selector:  rig.selector,
				namespace: "test",
				clientset: client,
				selfHeals: func(context.Context) bool { return true },
				nodeBound: true,
				patcher:   func(map[string]v1.ResourceRequirements) error { patches++; return nil },
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(ctx, fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if patches != tc.wantPatch {
				t.Errorf("template patches = %d, want %d", patches, tc.wantPatch)
			}
			// 1 owned-pod LIST + 2 node pages + 2 pod pages = 5 API calls total (vs 1001).
			if apiCalls > 6 {
				t.Errorf("apiCalls = %d, want <= 6 (batched paginated snapshot)", apiCalls)
			}
		})
	}
}

// TestResizeRunningPods_CrashLoopingRecoveryResize verifies Finding 3:
// when all replicas of a RestartContainer workload are crash-looping (affected
// managed container stopped in Waiting/CrashLoopBackOff), cpvpa allows one
// recovery resize per cycle to break the deadlock, while still refusing to
// interrupt a still-running restart-affected container.
func TestResizeRunningPods_CrashLoopingRecoveryResize(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}
	notReady := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}

	makeCrashing := func(name string) v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{notReady}, oldRes)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{{
			Name:         "main",
			RestartCount: 4,
			State:        v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		}}
		return p
	}

	// Subcase A: two OOM-looping replicas -> 1 recovery resize patched per cycle.
	t.Run("two crash-looping replicas allow one recovery resize", func(t *testing.T) {
		pods := []v1.Pod{makeCrashing("pod-a"), makeCrashing("pod-b")}
		var patched []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
				w.Header().Set("Content-Type", "application/json")
				w.Write(podListResponse(pods))
			case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
				name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
				patched = append(patched, name)
				p := makeCrashing(name)
				p.Spec.Containers[0].Resources = newMem
				w.Header().Set("Content-Type", "application/json")
				w.Write(podResponse(&p))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer server.Close()

		rig := newResizeRig(t, server)
		fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 2}
		r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
		if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(patched) != 1 || patched[0] != "pod-a" {
			t.Errorf("patched = %v, want [pod-a]", patched)
		}
	})

	// Subcase B: crash-looping managed app + running unmanaged sidecar -> still recovery resize.
	t.Run("crashing managed app with running unmanaged sidecar", func(t *testing.T) {
		podA := makeCrashing("pod-a")
		podA.Spec.Containers = append(podA.Spec.Containers, v1.Container{Name: "sidecar", Resources: oldRes})
		podA.Status.ContainerStatuses = append(podA.Status.ContainerStatuses, runningStatus("sidecar", &oldRes))
		if !affectedManagedContainersStopped(&podA, map[string]v1.ResourceRequirements{"main": newMem}) {
			t.Errorf("expected affectedManagedContainersStopped=true when only unmanaged sidecar is running")
		}
	})

	// Subcase C: two managed containers where one restart-affected container is still running -> NOT recovery.
	t.Run("second managed restart-affected container still running", func(t *testing.T) {
		podA := makeCrashing("pod-a")
		podA.Spec.Containers = append(podA.Spec.Containers, v1.Container{Name: "worker", Resources: oldRes, ResizePolicy: memRestart})
		podA.Status.ContainerStatuses = append(podA.Status.ContainerStatuses, runningStatus("worker", &oldRes))
		if affectedManagedContainersStopped(&podA, map[string]v1.ResourceRequirements{"main": newMem, "worker": newMem}) {
			t.Errorf("expected affectedManagedContainersStopped=false when managed restart-affected worker is running")
		}
	})
}

// TestResizeRunningPods_TemplatePatchFailureConsumesBudget verifies Finding 4:
// a failed template PATCH keeps the cycle disruption slot consumed and does
// not retry template PATCHes for subsequent stuck pods in the same cycle.
func TestResizeRunningPods_TemplatePatchFailureConsumesBudget(t *testing.T) {
	desired := reqs(t, "100m", "256Mi")
	oldRes := reqs(t, "100m", "128Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	podA := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
	podA.Spec.NodeName = "node-1"
	podA.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	podB := makePod("pod-b", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
	podB.Spec.NodeName = "node-2"
	podB.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	podC := makePod("pod-c", v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
	podC.Spec.NodeName = "node-3"
	podC.Spec.Containers[0].ResizePolicy = memRestart
	podC.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	// Self-healing: pod-a and pod-b both past grace; template patch fails once (not retried for pod-b).
	server := newPodListServer([]v1.Pod{podA, podB})
	defer server.Close()
	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a", "pod-b")
	templateCalls := 0
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(context.Context) bool { return true },
		patcher: func(map[string]v1.ResourceRequirements) error {
			templateCalls++
			return fmt.Errorf("500 lost response")
		},
		replicas: 2,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	res, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if templateCalls != 1 || res.Errors != 1 {
		t.Errorf("templateCalls=%d Errors=%d, want 1/1", templateCalls, res.Errors)
	}

	// Non-self-healing: failed template patch for pod-a consumes cycle.disrupted, blocking pod-c's restart resize.
	resizeCalls := 0
	server2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			w.Write(podListResponse([]v1.Pod{podA, podC}))
		case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
			resizeCalls++
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&podC))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server2.Close()
	rig2 := newResizeRig(t, server2)
	rig2.pastGrace("pod-a")
	fake2 := &fakeResizeTarget{
		selector:  rig2.selector,
		namespace: "test",
		clientset: rig2.client,
		selfHeals: func(context.Context) bool { return false },
		patcher:   func(map[string]v1.ResourceRequirements) error { return fmt.Errorf("500 lost response") },
		replicas:  2,
	}
	r2 := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{},
		clientset:      rig2.client,
		tracker:        rig2.tracker,
	}
	if _, err := r2.resizeRunningPods(context.Background(), fake2, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resizeCalls != 0 {
		t.Errorf("resizeCalls = %d, want 0 (failed template patch must consume cycle disruption budget)", resizeCalls)
	}
}

// TestResizeRunningPods_DirectFallbackChecksSiblingReadiness verifies
// Finding 5: multi-replica bare ReplicaSets and OnDelete StatefulSets require
// healthy siblings before direct eviction so consecutive polls cannot take down
// the last available replica.
func TestResizeRunningPods_DirectFallbackChecksSiblingReadiness(t *testing.T) {
	desired := cpuReq("200m")
	oldRes := cpuReq("100m")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	notReadyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}
	now := metav1.Now()

	stuckPod := func() v1.Pod {
		p := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}
	siblingPending := makePod("pod-b", v1.PodPending, []v1.PodCondition{notReadyCond}, desired)
	siblingTerminating := makePod("pod-b", v1.PodRunning, []v1.PodCondition{readyCond}, desired)
	siblingTerminating.DeletionTimestamp = &now
	siblingReady := makePod("pod-b", v1.PodRunning, []v1.PodCondition{readyCond}, desired)
	siblingReady.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &desired)}

	for _, tc := range []struct {
		name        string
		pods        []v1.Pod
		wantEvicted int
	}{
		{"unready Pending sibling blocks eviction", []v1.Pod{stuckPod(), siblingPending}, 0},
		{"terminating sibling blocks eviction", []v1.Pod{stuckPod(), siblingTerminating}, 0},
		{"missing replacement replica blocks eviction", []v1.Pod{stuckPod()}, 0},
		{"healthy Ready sibling allows eviction", []v1.Pod{stuckPod(), siblingReady}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evicted := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					evicted++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			fake := &fakeResizeTarget{
				selector:  rig.selector,
				namespace: "test",
				clientset: rig.client,
				selfHeals: func(context.Context) bool { return false },
				replicas:  2,
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if evicted != tc.wantEvicted {
				t.Errorf("evicted = %d, want %d", evicted, tc.wantEvicted)
			}
		})
	}
}

// TestResizeRunningPods_RolloutBlockedByPriorCycleRestart verifies Finding 6:
// a workload-wide template rollout is deferred while a sibling pod still has
// an unresolved Deferred restart-required resize from a previous cycle.
func TestResizeRunningPods_RolloutBlockedByPriorCycleRestart(t *testing.T) {
	desired := reqs(t, "100m", "256Mi")
	oldRes := reqs(t, "100m", "128Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	podStuck := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
	podStuck.Spec.NodeName = "node-1"
	podStuck.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	podDeferredRestart := makePod("pod-b", v1.PodRunning, append([]v1.PodCondition{readyCond}, deferredConds()...), desired)
	podDeferredRestart.Spec.NodeName = "node-2"
	podDeferredRestart.Spec.Containers[0].ResizePolicy = memRestart
	podDeferredRestart.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	server := newPodListServer([]v1.Pod{podStuck, podDeferredRestart})
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")
	templatePatches := 0
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(context.Context) bool { return true },
		patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
		replicas:  2,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if templatePatches != 0 {
		t.Errorf("templatePatches = %d, want 0 (sibling pod-b has Deferred restart from prior cycle)", templatePatches)
	}
}

// TestResizeRunningPods_SameCycleAdmissionConflictBlocksRollout verifies
// Finding 7: even when the stuck pod appears BEFORE the sibling whose /resize
// is mutated by an admission webhook in the same cycle, deferring the rollout
// until after the pod loop prevents the workload-wide template PATCH.
func TestResizeRunningPods_SameCycleAdmissionConflictBlocksRollout(t *testing.T) {
	desired := cpuReq("200m")
	oldRes := cpuReq("100m")
	mutated := cpuReq("150m")

	podStuck := makePod("pod-a", v1.PodRunning, infeasibleConds(), desired)
	podStuck.Spec.NodeName = "node-1"
	podStuck.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	podMutated := makePod("pod-b", v1.PodRunning, nil, oldRes)
	podMutated.Spec.NodeName = "node-2"
	podMutated.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
			w.Header().Set("Content-Type", "application/json")
			// Stuck pod-a listed BEFORE pod-b.
			w.Write(podListResponse([]v1.Pod{podStuck, podMutated}))
		case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-b/resize":
			// Admission webhook rewrites 200m -> 150m.
			resp := podMutated
			resp.Spec.Containers = []v1.Container{{Name: "main", Resources: mutated}}
			w.Header().Set("Content-Type", "application/json")
			w.Write(podResponse(&resp))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	rig := newResizeRig(t, server)
	rig.pastGrace("pod-a")
	templatePatches := 0
	fake := &fakeResizeTarget{
		selector:  rig.selector,
		namespace: "test",
		clientset: rig.client,
		selfHeals: func(context.Context) bool { return true },
		patcher:   func(map[string]v1.ResourceRequirements) error { templatePatches++; return nil },
		replicas:  2,
	}
	r := &podResizer{
		resizeMode:     ResizeModeInPlaceOrRecreate,
		fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
		clock:          clock.RealClock{},
		clientset:      rig.client,
		tracker:        rig.tracker,
	}
	res, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.ExternalConflict != 1 {
		t.Errorf("ExternalConflict = %d, want 1", res.ExternalConflict)
	}
	if templatePatches != 0 {
		t.Errorf("templatePatches = %d, want 0 (admission mutation on pod-b must block rollout even when pod-a came first)", templatePatches)
	}
}

// TestResizeRunningPods_TerminalPodsIgnoredInAvailability verifies Finding 1:
// retained Failed (e.g. Evicted) or Succeeded pods never inflate
// effectiveReplicas or block RestartContainer resizes / targeted evictions,
// whereas a genuinely terminating non-terminal sibling still blocks.
func TestResizeRunningPods_TerminalPodsIgnoredInAvailability(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}
	now := metav1.Now()

	makeReady := func(name string, res v1.ResourceRequirements) v1.Pod {
		p := makePod(name, v1.PodRunning, []v1.PodCondition{readyCond}, res)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &res)}
		return p
	}
	failedPod := makePod("app-evicted", v1.PodFailed, nil, oldRes)
	succeededPod := makePod("app-done", v1.PodSucceeded, nil, oldRes)
	terminatingPod := makeReady("app-term", newMem)
	terminatingPod.DeletionTimestamp = &now

	for _, tc := range []struct {
		name        string
		replicas    int32
		pods        []v1.Pod
		wantPatched int
	}{
		{"two Ready + one Failed", 2, []v1.Pod{makeReady("app-a", oldRes), makeReady("app-b", newMem), failedPod}, 1},
		{"two Ready + one Succeeded", 2, []v1.Pod{makeReady("app-a", oldRes), makeReady("app-b", newMem), succeededPod}, 1},
		{"singleton + one Failed", 1, []v1.Pod{makeReady("app-a", oldRes), failedPod}, 1},
		{"two Ready + terminating sibling blocks", 2, []v1.Pod{makeReady("app-a", oldRes), terminatingPod}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patched := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					patched++
					p := makeReady("app-a", newMem)
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&p))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: tc.replicas}
			r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if patched != tc.wantPatched {
				t.Errorf("patched = %d, want %d", patched, tc.wantPatched)
			}
		})
	}

	// Targeted fallback eviction with a retained Failed sibling also succeeds.
	t.Run("targeted eviction with retained Failed pod", func(t *testing.T) {
		podStuck := makePod("app-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), newMem)
		podStuck.Spec.NodeName = "node-1"
		podStuck.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		podHealthy := makeReady("app-b", newMem)
		evicted := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
				w.Header().Set("Content-Type", "application/json")
				w.Write(podListResponse([]v1.Pod{podStuck, podHealthy, failedPod}))
			case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
				evicted++
				w.WriteHeader(http.StatusCreated)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer server.Close()

		rig := newResizeRig(t, server)
		rig.pastGrace("app-a")
		fake := &fakeResizeTarget{
			selector:               rig.selector,
			namespace:              "test",
			clientset:              rig.client,
			selfHeals:              func(context.Context) bool { return true },
			templateAlreadyCurrent: true,
			podRecreatesAtDesired:  true,
			replicas:               2,
		}
		r := &podResizer{
			resizeMode:     ResizeModeInPlaceOrRecreate,
			fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
			clock:          clock.RealClock{},
			clientset:      rig.client,
			tracker:        rig.tracker,
		}
		if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if evicted != 1 {
			t.Errorf("evicted = %d, want 1", evicted)
		}
	})
}

// TestResizeRunningPods_DaemonSetReplacementUsesTemplate verifies Finding 2:
// DaemonSet fit checks (both OnDelete and RollingUpdate) use the current
// workload template merged with desired while preserving live-only injected
// sidecars and pod overhead.
func TestResizeRunningPods_DaemonSetReplacementUsesTemplate(t *testing.T) {
	desired := cpuReq("2")
	cur := cpuReq("100m")

	makeAgent := func(extraLiveSidecar bool) v1.Pod {
		p := makePod("ds-a", v1.PodRunning, nil, cur)
		p.Spec.NodeName = "node-1"
		if extraLiveSidecar {
			p.Spec.Containers = append(p.Spec.Containers, v1.Container{Name: "injected", Resources: cpuReq("3")})
		}
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)}
		return p
	}

	for _, tc := range []struct {
		name      string
		selfHeals bool
		pod       v1.Pod
		tmpl      *v1.PodSpec
		wantAct   int
	}{
		{
			name:      "OnDelete template adds 3 CPU sidecar -> 5 CPU > 4 CPU node",
			selfHeals: false,
			pod:       makeAgent(false),
			tmpl: &v1.PodSpec{Containers: []v1.Container{
				{Name: "main", Resources: cur},
				{Name: "new-sidecar", Resources: cpuReq("3")},
			}},
			wantAct: 0,
		},
		{
			name:      "OnDelete template raises init container to 5 CPU -> blocked",
			selfHeals: false,
			pod:       makeAgent(false),
			tmpl: &v1.PodSpec{
				InitContainers: []v1.Container{{Name: "init", Resources: cpuReq("5")}},
				Containers:     []v1.Container{{Name: "main", Resources: cur}},
			},
			wantAct: 0,
		},
		{
			name:      "RollingUpdate template adds 3 CPU sidecar -> blocked",
			selfHeals: true,
			pod:       makeAgent(false),
			tmpl: &v1.PodSpec{Containers: []v1.Container{
				{Name: "main", Resources: cur},
				{Name: "new-sidecar", Resources: cpuReq("3")},
			}},
			wantAct: 0,
		},
		{
			name:      "Live-only injected 3 CPU sidecar preserved -> 5 CPU > 4 CPU node",
			selfHeals: false,
			pod:       makeAgent(true),
			tmpl:      &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: cur}}},
			wantAct:   0,
		},
		{
			name:      "Unchanged template fits on 4 CPU node",
			selfHeals: false,
			pod:       makeAgent(false),
			tmpl:      &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: cur}}},
			wantAct:   1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acted := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse([]v1.Pod{tc.pod}))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes":
					b, _ := json.Marshal(&v1.NodeList{
						TypeMeta: metav1.TypeMeta{Kind: "NodeList", APIVersion: "v1"},
						Items: []v1.Node{{
							ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
							Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi")}},
						}},
					})
					w.Header().Set("Content-Type", "application/json")
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes/node-1":
					serveNodeFit(w, req, "4", "8Gi", nil)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse([]v1.Pod{tc.pod}))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					acted++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("ds-a")
			fake := &fakeResizeTarget{
				selector:        rig.selector,
				namespace:       "test",
				clientset:       rig.client,
				selfHeals:       func(context.Context) bool { return tc.selfHeals },
				nodeBound:       true,
				templatePodSpec: tc.tmpl,
				patcher: func(map[string]v1.ResourceRequirements) error {
					if tc.selfHeals {
						acted++
					}
					return nil
				},
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if acted != tc.wantAct {
				t.Errorf("acted = %d, want %d", acted, tc.wantAct)
			}
		})
	}
}

// TestResizeRunningPods_OrderedReadyStatefulSetRecovery verifies Finding 3:
// on an OrderedReady OnDelete StatefulSet, a persistently unready lower
// ordinal with missing higher ordinals can be evicted to break the deadlock,
// while Ready pods, terminating siblings, and PDB-blocked pods remain protected.
func TestResizeRunningPods_OrderedReadyStatefulSetRecovery(t *testing.T) {
	desired := cpuReq("200m")
	cur := cpuReq("100m")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	notReadyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}
	now := metav1.Now()

	makeDB0 := func(ready bool) v1.Pod {
		cond := notReadyCond
		if ready {
			cond = readyCond
		}
		p := makePod("db-0", v1.PodRunning, []v1.PodCondition{cond}, cur)
		p.Spec.NodeName = "node-1"
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", nil)} // unsupported node -> rejected -> fallback
		return p
	}
	termSibling := makePod("db-1", v1.PodRunning, []v1.PodCondition{notReadyCond}, desired)
	termSibling.DeletionTimestamp = &now

	for _, tc := range []struct {
		name        string
		pods        []v1.Pod
		pdbBlock    bool
		wantEvicted int
		wantBlocked int
	}{
		{"unready db-0 with missing db-1 -> recovered", []v1.Pod{makeDB0(false)}, false, 1, 0},
		{"ready db-0 with missing db-1 -> protected", []v1.Pod{makeDB0(true)}, false, 0, 0},
		{"unready db-0 with terminating db-1 -> protected", []v1.Pod{makeDB0(false), termSibling}, false, 0, 0},
		{"unready db-0 with restrictive PDB -> blocked", []v1.Pod{makeDB0(false)}, true, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evicted := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					if tc.pdbBlock {
						st := metav1.Status{
							TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
							Status:   metav1.StatusFailure,
							Reason:   metav1.StatusReasonTooManyRequests,
							Code:     http.StatusTooManyRequests,
						}
						b, _ := json.Marshal(st)
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusTooManyRequests)
						w.Write(b)
						return
					}
					evicted++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("db-0")
			fake := &fakeResizeTarget{
				selector:     rig.selector,
				namespace:    "test",
				clientset:    rig.client,
				selfHeals:    func(context.Context) bool { return false },
				replicas:     2,
				orderedReady: true,
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			res, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if evicted != tc.wantEvicted || res.EvictionBlocked != tc.wantBlocked {
				t.Errorf("evicted=%d EvictionBlocked=%d, want %d/%d", evicted, res.EvictionBlocked, tc.wantEvicted, tc.wantBlocked)
			}
		})
	}
}

// TestOtherPodRequests_PodLevelAllocatedAndInitSidecar verifies Findings 4 & 5:
// pod.Status.AllocatedResources is accounted for in peer resource consumption,
// and an ordinary init container larger than app+sidecars is combined via a
// post-loop max rather than adding subsequent sidecars on top of the init peak.
func TestOtherPodRequests_PodLevelAllocatedAndInitSidecar(t *testing.T) {
	// Finding 4: pod-level AllocatedResources (3 CPU) > spec/status (1 CPU).
	podLevel := makePod("peer-podlevel", v1.PodRunning, nil, cpuReq("1"))
	podLevel.Spec.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}}
	podLevel.Status.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}}
	podLevel.Status.AllocatedResources = v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("3"),
		v1.ResourceMemory: resource.MustParse("6Gi"),
	}
	got := otherPodRequests(&podLevel)
	if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("3")) != 0 {
		t.Errorf("pod-level allocated cpu = %s, want 3", cpu.String())
	}
	if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("6Gi")) != 0 {
		t.Errorf("pod-level allocated memory = %s, want 6Gi", mem.String())
	}

	// Finding 5: ordinary init (3 CPU) before restartable sidecar (1 CPU) + app (1 CPU) -> effective 3 CPU (not 4).
	always := v1.ContainerRestartPolicyAlways
	initPod := v1.Pod{
		Spec: v1.PodSpec{
			InitContainers: []v1.Container{
				{Name: "initialize", Resources: cpuReq("3")},
				{Name: "sidecar", RestartPolicy: &always, Resources: cpuReq("1")},
			},
			Containers: []v1.Container{
				{Name: "main", Resources: cpuReq("1")},
			},
		},
	}
	if q := podRequests(&initPod.Spec, initPod.Spec.Containers)[v1.ResourceCPU]; q.Cmp(resource.MustParse("3")) != 0 {
		t.Errorf("podRequests cpu = %s, want 3", q.String())
	}
	if q := otherPodRequests(&initPod)[v1.ResourceCPU]; q.Cmp(resource.MustParse("3")) != 0 {
		t.Errorf("otherPodRequests cpu = %s, want 3", q.String())
	}
}

// TestResizeRunningPods_Eviction404Or409BlocksSiblingDisruption verifies 1.1:
// when a targeted eviction returns 404 or 409, the availability snapshot is
// now stale so cpvpa keeps the disruption slot consumed for the cycle and does
// not patch a RestartContainer sibling (while non-disruptive resizes continue).
func TestResizeRunningPods_Eviction404Or409BlocksSiblingDisruption(t *testing.T) {
	desired := reqs(t, "100m", "256Mi")
	oldRes := reqs(t, "100m", "128Mi")
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}

	for _, tc := range []struct {
		name   string
		status int
		reason metav1.StatusReason
	}{
		{"404 NotFound keeps disruption slot consumed", http.StatusNotFound, metav1.StatusReasonNotFound},
		{"409 Conflict keeps disruption slot consumed", http.StatusConflict, metav1.StatusReasonConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			podA := makePod("pod-a", v1.PodRunning, append([]v1.PodCondition{readyCond}, infeasibleConds()...), desired)
			podA.Spec.NodeName = "node-1"
			podA.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

			podB := makePod("pod-b", v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
			podB.Spec.NodeName = "node-2"
			podB.Spec.Containers[0].ResizePolicy = memRestart
			podB.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}

			podC := makePod("pod-c", v1.PodRunning, []v1.PodCondition{readyCond}, oldRes)
			podC.Spec.NodeName = "node-3"
			podC.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)} // NotRequired

			var resized []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse([]v1.Pod{podA, podB, podC}))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					b, _ := json.Marshal(metav1.Status{
						TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
						Status:   metav1.StatusFailure,
						Reason:   tc.reason,
						Code:     int32(tc.status),
					})
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					w.Write(b)
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					name := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/api/v1/namespaces/test/pods/"), "/resize")
					resized = append(resized, name)
					resp := podC
					resp.Spec.Containers[0].Resources = desired
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&resp))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("pod-a")
			fake := &fakeResizeTarget{
				selector:               rig.selector,
				namespace:              "test",
				clientset:              rig.client,
				selfHeals:              func(context.Context) bool { return true },
				templateAlreadyCurrent: true,
				podRecreatesAtDesired:  true,
				replicas:               3,
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": desired}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			// pod-b (RestartContainer) must NOT be resized; pod-c (NotRequired) still is.
			if len(resized) != 1 || resized[0] != "pod-c" {
				t.Errorf("resized = %v, want [pod-c] (pod-b must be blocked after stale snapshot %d)", resized, tc.status)
			}
		})
	}
}

// TestReplacementPodRequests_DefaultsRequestsFromLimits verifies 1.2:
// limit-only containers (regular and init) default cpu/memory requests to their
// limits when computing DaemonSet replacement fit, without mutating explicit
// requests that are already lower than limits.
func TestReplacementPodRequests_DefaultsRequestsFromLimits(t *testing.T) {
	livePod := makePod("ds-a", v1.PodRunning, nil, cpuReq("100m"))
	tmpl := &v1.PodSpec{
		InitContainers: []v1.Container{{
			Name: "init",
			Resources: v1.ResourceRequirements{
				Limits: v1.ResourceList{v1.ResourceMemory: resource.MustParse("6Gi")},
			},
		}},
		Containers: []v1.Container{
			{Name: "main", Resources: cpuReq("100m")},
			{Name: "sidecar", Resources: v1.ResourceRequirements{
				Limits: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")},
			}},
			{Name: "explicit", Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("500m")},
				Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2")},
			}},
		},
	}
	got := replacementPodRequests(&livePod, tmpl, map[string]v1.ResourceRequirements{"main": cpuReq("2")})
	// main(2) + sidecar(defaulted 3) + explicit(500m) = 5500m CPU; init defaulted 6Gi memory.
	if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("5500m")) != 0 {
		t.Errorf("replacement cpu = %s, want 5500m", cpu.String())
	}
	if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("6Gi")) != 0 {
		t.Errorf("replacement memory = %s, want 6Gi", mem.String())
	}
}

// TestResizeRunningPods_OrderedReadyStatefulSetRestartRecovery verifies 1.4:
// on an OrderedReady OnDelete StatefulSet, a Running but NotReady db-0 needing
// a RestartContainer resize is allowed to proceed even while db-1 is missing,
// while a Ready db-0 or terminating sibling remains protected.
func TestResizeRunningPods_OrderedReadyStatefulSetRestartRecovery(t *testing.T) {
	oldRes := reqs(t, "100m", "128Mi")
	newMem := reqs(t, "100m", "256Mi")
	memRestart := []v1.ContainerResizePolicy{{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer}}
	readyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue}
	notReadyCond := v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse}
	now := metav1.Now()

	makeDB0 := func(ready bool) v1.Pod {
		cond := notReadyCond
		if ready {
			cond = readyCond
		}
		p := makePod("db-0", v1.PodRunning, []v1.PodCondition{cond}, oldRes)
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &oldRes)}
		return p
	}
	termDB1 := makePod("db-1", v1.PodRunning, []v1.PodCondition{notReadyCond}, newMem)
	termDB1.DeletionTimestamp = &now

	for _, tc := range []struct {
		name         string
		pods         []v1.Pod
		orderedReady bool
		wantPatched  int
	}{
		{"OrderedReady unready db-0 with missing db-1 -> patched", []v1.Pod{makeDB0(false)}, true, 1},
		{"OrderedReady ready db-0 with missing db-1 -> protected", []v1.Pod{makeDB0(true)}, true, 0},
		{"OrderedReady unready db-0 with terminating db-1 -> protected", []v1.Pod{makeDB0(false), termDB1}, true, 0},
		{"Parallel StatefulSet unready db-0 with missing db-1 -> protected", []v1.Pod{makeDB0(false)}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patched := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Header().Set("Content-Type", "application/json")
					w.Write(podListResponse(tc.pods))
				case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
					patched++
					p := makeDB0(false)
					p.Spec.Containers[0].Resources = newMem
					w.Header().Set("Content-Type", "application/json")
					w.Write(podResponse(&p))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			fake := &fakeResizeTarget{
				selector:     rig.selector,
				namespace:    "test",
				clientset:    rig.client,
				replicas:     2,
				orderedReady: tc.orderedReady,
			}
			r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
			if _, err := r.resizeRunningPods(context.Background(), fake, map[string]v1.ResourceRequirements{"main": newMem}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if patched != tc.wantPatched {
				t.Errorf("patched = %d, want %d", patched, tc.wantPatched)
			}
		})
	}
}

// TestResizeRunningPods_NonRestartingResizeTransientBlocksSiblingDisruption
// verifies that when a non-restarting /resize PATCH hits 404, 409, or a UID
// immutability error, the cycle's availability snapshot is marked stale so
// subsequent restart-required resizes, targeted evictions, and deferred
// rollouts are blocked in the same cycle while non-disruptive resizes continue
// and a fresh cycle restores eligibility.
func TestResizeRunningPods_NonRestartingResizeTransientBlocksSiblingDisruption(t *testing.T) {
	desired := map[string]v1.ResourceRequirements{"main": reqs(t, "100m", "256Mi")}
	memRestart := []v1.ContainerResizePolicy{
		{ResourceName: v1.ResourceCPU, RestartPolicy: v1.NotRequired},
		{ResourceName: v1.ResourceMemory, RestartPolicy: v1.RestartContainer},
	}
	makeReady := func(name, cpu, mem string, conds []v1.PodCondition) v1.Pod {
		r := reqs(t, cpu, mem)
		p := makePod(name, v1.PodRunning, conds, r)
		p.Spec.NodeName = "node-1"
		p.ResourceVersion = "10"
		p.Spec.Containers[0].ResizePolicy = memRestart
		p.Status.Conditions = append(p.Status.Conditions, v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue})
		p.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &r)}
		return p
	}

	writeStatus := func(w http.ResponseWriter, code int, msg string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		b, _ := json.Marshal(&metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure,
			Code:     int32(code),
			Reason:   map[int]metav1.StatusReason{404: metav1.StatusReasonNotFound, 409: metav1.StatusReasonConflict, 422: metav1.StatusReasonInvalid}[code],
			Message:  msg,
		})
		w.Write(b)
	}

	t.Run("404_and_422_uid_mismatch_block_sibling_restart_but_allow_non_disruptive", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			code int
			msg  string
		}{
			{"404", http.StatusNotFound, "pod not found"},
			{"409", http.StatusConflict, "resourceVersion conflict"},
			{"422_uid_immutable", http.StatusUnprocessableEntity, "Pod \"pod-a\" is invalid: metadata.uid: Invalid value: \"pod-a\": field is immutable"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				podA := makeReady("pod-a", "50m", "256Mi", nil)  // CPU-only (non-restarting)
				podB := makeReady("pod-b", "100m", "128Mi", nil) // memory (RestartContainer)
				podC := makeReady("pod-c", "50m", "256Mi", nil)  // CPU-only (non-restarting)
				var patched []string
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					switch {
					case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
						w.Header().Set("Content-Type", "application/json")
						w.Write(podListResponse([]v1.Pod{podA, podB, podC}))
					case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/resize":
						writeStatus(w, tc.code, tc.msg)
					case req.Method == "PATCH" && strings.HasSuffix(req.URL.Path, "/resize"):
						parts := strings.Split(req.URL.Path, "/")
						name := parts[len(parts)-2]
						patched = append(patched, name)
						p := makeReady(name, "100m", "256Mi", nil)
						w.Header().Set("Content-Type", "application/json")
						w.Write(podResponse(&p))
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer server.Close()

				rig := newResizeRig(t, server)
				fake := &fakeResizeTarget{selector: rig.selector, namespace: "test", clientset: rig.client, replicas: 3}
				r := &podResizer{resizeMode: ResizeModeInPlace, clock: clock.RealClock{}, clientset: rig.client, tracker: rig.tracker}
				res, err := r.resizeRunningPods(context.Background(), fake, desired)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if res.Transient != 1 {
					t.Errorf("Transient = %d, want 1", res.Transient)
				}
				// pod-b (RestartContainer) must be blocked; pod-c (non-disruptive CPU) must proceed.
				if len(patched) != 1 || patched[0] != "pod-c" {
					t.Errorf("patched = %v, want [pod-c]", patched)
				}
			})
		}
	})

	t.Run("409_blocks_targeted_eviction_and_404_blocks_deferred_rollout", func(t *testing.T) {
		for _, tc := range []struct {
			name                  string
			code                  int
			podRecreatesAtDesired bool
		}{
			{"409_blocks_targeted_eviction", http.StatusConflict, true},
			{"404_blocks_deferred_rollout", http.StatusNotFound, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				podA := makeReady("pod-a", "50m", "256Mi", nil) // CPU-only non-restarting
				podB := makeReady("pod-b", "100m", "256Mi", infeasibleConds())
				actualB := reqs(t, "100m", "128Mi")
				podB.Status.ContainerStatuses = []v1.ContainerStatus{runningStatus("main", &actualB)}

				evictions := 0
				templatePatches := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					switch {
					case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
						w.Header().Set("Content-Type", "application/json")
						w.Write(podListResponse([]v1.Pod{podA, podB}))
					case req.Method == "PATCH" && req.URL.Path == "/api/v1/namespaces/test/pods/pod-a/resize":
						writeStatus(w, tc.code, "stale pod")
					case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
						evictions++
						w.WriteHeader(http.StatusCreated)
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer server.Close()

				rig := newResizeRig(t, server)
				rig.pastGrace("pod-b")
				fake := &fakeResizeTarget{
					selector:              rig.selector,
					namespace:             "test",
					clientset:             rig.client,
					replicas:              2,
					selfHeals:             func(context.Context) bool { return true },
					podRecreatesAtDesired: tc.podRecreatesAtDesired,
					patcher: func(map[string]v1.ResourceRequirements) error {
						templatePatches++
						return nil
					},
				}
				r := &podResizer{
					resizeMode:     ResizeModeInPlaceOrRecreate,
					fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
					clock:          clock.RealClock{},
					clientset:      rig.client,
					tracker:        rig.tracker,
				}
				if _, err := r.resizeRunningPods(context.Background(), fake, desired); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if evictions != 0 || templatePatches != 0 {
					t.Errorf("evictions=%d templatePatches=%d, want 0/0", evictions, templatePatches)
				}
			})
		}
	})
}

// TestReplacementPodRequests_InjectedRestartableInitSidecarOrder verifies that
// live-only admission-injected restartable init containers (native sidecars)
// are conservatively placed ahead of template init containers so their
// resource consumption counts alongside subsequent ordinary init containers.
func TestReplacementPodRequests_InjectedRestartableInitSidecarOrder(t *testing.T) {
	always := v1.ContainerRestartPolicyAlways
	desired := map[string]v1.ResourceRequirements{"agent": cpuReq("1")}

	t.Run("injected_sidecar_before_increased_ordinary_init", func(t *testing.T) {
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				InitContainers: []v1.Container{
					{Name: "injected-proxy", RestartPolicy: &always, Resources: cpuReq("1")},
					{Name: "setup", Resources: cpuReq("2")},
				},
				Containers: []v1.Container{{Name: "agent", Resources: cpuReq("1")}},
			},
		}
		tmpl := &v1.PodSpec{
			InitContainers: []v1.Container{
				{Name: "setup", Resources: cpuReq("4")},
			},
			Containers: []v1.Container{{Name: "agent", Resources: cpuReq("1")}},
		}
		got := replacementPodRequests(pod, tmpl, desired)
		cpu := got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("5")) != 0 {
			t.Errorf("replacement cpu = %s, want 5 (1 injected sidecar + 4 setup init)", cpu.String())
		}
	})

	t.Run("multiple_injected_sidecars_before_ordinary_init", func(t *testing.T) {
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				InitContainers: []v1.Container{
					{Name: "injected-a", RestartPolicy: &always, Resources: cpuReq("1")},
					{Name: "injected-b", RestartPolicy: &always, Resources: cpuReq("500m")},
					{Name: "setup", Resources: cpuReq("2")},
				},
				Containers: []v1.Container{{Name: "agent", Resources: cpuReq("1")}},
			},
		}
		tmpl := &v1.PodSpec{
			InitContainers: []v1.Container{{Name: "setup", Resources: cpuReq("3")}},
			Containers:     []v1.Container{{Name: "agent", Resources: cpuReq("1")}},
		}
		got := replacementPodRequests(pod, tmpl, desired)
		cpu := got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("4500m")) != 0 {
			t.Errorf("replacement cpu = %s, want 4500m", cpu.String())
		}
	})

	t.Run("template_ordinary_init_before_template_sidecar_retains_accounting", func(t *testing.T) {
		tmpl := &v1.PodSpec{
			InitContainers: []v1.Container{
				{Name: "setup", Resources: cpuReq("3")},
				{Name: "tmpl-sidecar", RestartPolicy: &always, Resources: cpuReq("1")},
			},
			Containers: []v1.Container{{Name: "agent", Resources: cpuReq("1")}},
		}
		pod := &v1.Pod{Spec: *tmpl.DeepCopy()}
		got := replacementPodRequests(pod, tmpl, desired)
		cpu := got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("3")) != 0 {
			t.Errorf("replacement cpu = %s, want 3 (setup=3 > steady=2)", cpu.String())
		}
	})
}

// TestReplacementPodRequests_AdmissionDefaultedLiveRequests verifies that
// replacementPodRequests conservatively retains live pod requests (e.g.
// populated by a namespace LimitRange) when the workload template leaves a
// cpu/memory dimension unspecified, while letting explicit template requests
// and limits take precedence. It also covers both OnDelete and RollingUpdate
// DaemonSet fallback paths.
func TestReplacementPodRequests_AdmissionDefaultedLiveRequests(t *testing.T) {
	t.Run("unmanaged_sidecar_and_init_admission_defaulted_requests_retained", func(t *testing.T) {
		desired := map[string]v1.ResourceRequirements{"agent": cpuReq("2")}
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				InitContainers: []v1.Container{{Name: "init", Resources: cpuReq("4")}},
				Containers: []v1.Container{
					{Name: "agent", Resources: cpuReq("100m")},
					{Name: "sidecar", Resources: cpuReq("3")},
				},
			},
		}
		tmpl := &v1.PodSpec{
			InitContainers: []v1.Container{{Name: "init"}}, // LimitRange defaults cpu=4 on admission
			Containers: []v1.Container{
				{Name: "agent", Resources: cpuReq("100m")},
				{Name: "sidecar"}, // LimitRange defaults cpu=3 on admission
			},
		}
		got := replacementPodRequests(pod, tmpl, desired)
		cpu := got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("5")) != 0 {
			t.Errorf("replacement cpu = %s, want 5 (2 desired agent + 3 defaulted sidecar > 4 defaulted init)", cpu.String())
		}

		// When init container's defaulted request exceeds steady-state (2+1=3), init peak wins.
		pod.Spec.Containers[1].Resources = cpuReq("1")
		got = replacementPodRequests(pod, tmpl, desired)
		cpu = got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("4")) != 0 {
			t.Errorf("replacement cpu = %s, want 4 (defaulted init=4 > steady=3)", cpu.String())
		}
	})

	t.Run("explicit_template_reduction_takes_precedence_over_larger_live_request", func(t *testing.T) {
		desired := map[string]v1.ResourceRequirements{"agent": cpuReq("2")}
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				Containers: []v1.Container{
					{Name: "agent", Resources: cpuReq("100m")},
					{Name: "sidecar", Resources: cpuReq("3")},
				},
			},
		}
		tmpl := &v1.PodSpec{
			Containers: []v1.Container{
				{Name: "agent", Resources: cpuReq("100m")},
				{Name: "sidecar", Resources: cpuReq("500m")}, // explicitly reduced in template
			},
		}
		got := replacementPodRequests(pod, tmpl, desired)
		cpu := got[v1.ResourceCPU]
		if cpu.Cmp(resource.MustParse("2500m")) != 0 {
			t.Errorf("replacement cpu = %s, want 2500m (explicit template 500m must win over live 3)", cpu.String())
		}
	})

	for _, tc := range []struct {
		name      string
		selfHeals bool
	}{
		{"OnDelete_DaemonSet_skips_eviction", false},
		{"RollingUpdate_DaemonSet_skips_rollout", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desired := map[string]v1.ResourceRequirements{"agent": cpuReq("2")}
			pod := makePod("ds-a", v1.PodRunning, nil, cpuReq("100m"))
			pod.Spec.NodeName = "node-1"
			pod.Spec.Containers = []v1.Container{
				{Name: "agent", Resources: cpuReq("100m")},
				{Name: "sidecar", Resources: cpuReq("3")}, // admission-defaulted via LimitRange
			}
			pod.Status.ContainerStatuses = []v1.ContainerStatus{{
				Name:      "agent",
				State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
				Resources: nil, // unsupported node -> rejected -> fallback
			}}
			tmpl := &v1.PodSpec{
				Containers: []v1.Container{
					{Name: "agent", Resources: cpuReq("100m")},
					{Name: "sidecar"}, // unspecified in template
				},
			}

			evictions := 0
			templatePatches := 0
			node := v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi")}},
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Write(podListResponse([]v1.Pod{pod}))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes/node-1":
					b, _ := json.Marshal(&node)
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes":
					b, _ := json.Marshal(&v1.NodeList{Items: []v1.Node{node}})
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					w.Write(podListResponse([]v1.Pod{pod}))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					evictions++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("ds-a")
			fake := &fakeResizeTarget{
				selector:        rig.selector,
				namespace:       "test",
				clientset:       rig.client,
				nodeBound:       true,
				selfHeals:       func(context.Context) bool { return tc.selfHeals },
				templatePodSpec: tmpl,
				patcher: func(map[string]v1.ResourceRequirements) error {
					templatePatches++
					return nil
				},
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			res, err := r.resizeRunningPods(context.Background(), fake, desired)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if evictions != 0 || templatePatches != 0 {
				t.Errorf("evictions=%d templatePatches=%d, want 0/0 (2+3=5 CPU > 4 CPU node)", evictions, templatePatches)
			}
			if res.FallbackSkippedNodeBound != 1 {
				t.Errorf("FallbackSkippedNodeBound = %d, want 1", res.FallbackSkippedNodeBound)
			}
		})
	}
}

// TestReplacementPodRequests_PodLevelLimitDefaulting verifies that
// replacementPodRequests mirrors Kubernetes pod-level request defaulting:
// a pod-level cpu/memory limit defaults the pod-level request when neither a
// pod-level request nor any container request specifies that resource, while
// explicit container or pod-level requests take precedence. Covers both
// OnDelete and RollingUpdate DaemonSet fallback paths.
func TestReplacementPodRequests_PodLevelLimitDefaulting(t *testing.T) {
	t.Run("pod_level_memory_limit_defaults_when_no_memory_requests", func(t *testing.T) {
		pod := &v1.Pod{Spec: v1.PodSpec{Containers: []v1.Container{{Name: "agent", Resources: cpuReq("100m")}}}}
		tmpl := &v1.PodSpec{
			Resources:  &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceMemory: resource.MustParse("9Gi")}},
			Containers: []v1.Container{{Name: "agent", Resources: cpuReq("2")}},
		}
		got := replacementPodRequests(pod, tmpl, map[string]v1.ResourceRequirements{"agent": cpuReq("2")})
		if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("9Gi")) != 0 {
			t.Errorf("replacement memory = %s, want 9Gi", mem.String())
		}
		if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("2")) != 0 {
			t.Errorf("replacement cpu = %s, want 2", cpu.String())
		}
	})

	t.Run("pod_level_cpu_limit_defaults_when_no_cpu_requests", func(t *testing.T) {
		memReq := v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("256Mi")}}
		pod := &v1.Pod{Spec: v1.PodSpec{Containers: []v1.Container{{Name: "agent", Resources: memReq}}}}
		tmpl := &v1.PodSpec{
			Resources:  &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5")}},
			Containers: []v1.Container{{Name: "agent", Resources: memReq}},
		}
		got := replacementPodRequests(pod, tmpl, map[string]v1.ResourceRequirements{"agent": memReq})
		if cpu := got[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("5")) != 0 {
			t.Errorf("replacement cpu = %s, want 5", cpu.String())
		}
	})

	t.Run("explicit_container_request_prevents_pod_level_limit_defaulting", func(t *testing.T) {
		ctrReq := reqs(t, "2", "1Gi")
		pod := &v1.Pod{Spec: v1.PodSpec{Containers: []v1.Container{{Name: "agent", Resources: ctrReq}}}}
		tmpl := &v1.PodSpec{
			Resources:  &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceMemory: resource.MustParse("9Gi")}},
			Containers: []v1.Container{{Name: "agent", Resources: ctrReq}},
		}
		got := replacementPodRequests(pod, tmpl, map[string]v1.ResourceRequirements{"agent": ctrReq})
		if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("1Gi")) != 0 {
			t.Errorf("replacement memory = %s, want 1Gi (explicit container request beats pod limit)", mem.String())
		}
	})

	t.Run("explicit_pod_level_request_takes_precedence_over_pod_level_limit", func(t *testing.T) {
		pod := &v1.Pod{Spec: v1.PodSpec{Containers: []v1.Container{{Name: "agent", Resources: cpuReq("100m")}}}}
		tmpl := &v1.PodSpec{
			Resources: &v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("2Gi")},
				Limits:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("9Gi")},
			},
			Containers: []v1.Container{{Name: "agent", Resources: cpuReq("2")}},
		}
		got := replacementPodRequests(pod, tmpl, map[string]v1.ResourceRequirements{"agent": cpuReq("2")})
		if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("2Gi")) != 0 {
			t.Errorf("replacement memory = %s, want 2Gi (explicit pod request beats pod limit)", mem.String())
		}
	})

	t.Run("removed_live_container_and_init_requests_do_not_suppress_pod_level_defaulting", func(t *testing.T) {
		// Older live pod had container memory=64Mi and init memory=64Mi, both
		// removed in the newer template which sets a 9Gi pod-level memory limit.
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				InitContainers: []v1.Container{{Name: "init", Resources: reqs(t, "100m", "64Mi")}},
				Containers:     []v1.Container{{Name: "agent", Resources: reqs(t, "100m", "64Mi")}},
			},
		}
		tmpl := &v1.PodSpec{
			Resources:      &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceMemory: resource.MustParse("9Gi")}},
			InitContainers: []v1.Container{{Name: "init", Resources: cpuReq("100m")}},
			Containers:     []v1.Container{{Name: "agent", Resources: cpuReq("2")}},
		}
		got := replacementPodRequests(pod, tmpl, map[string]v1.ResourceRequirements{"agent": cpuReq("2")})
		if mem := got[v1.ResourceMemory]; mem.Cmp(resource.MustParse("9Gi")) != 0 {
			t.Errorf("replacement memory = %s, want 9Gi (live 64Mi must not suppress pod-level defaulting)", mem.String())
		}

		// Equivalent CPU scenario: live pod had cpu=100m, newer template drops
		// container CPU request and sets pod-level CPU limit=5.
		memOnly := v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("256Mi")}}
		podCPU := &v1.Pod{
			Spec: v1.PodSpec{
				Containers: []v1.Container{{Name: "agent", Resources: reqs(t, "100m", "256Mi")}},
			},
		}
		tmplCPU := &v1.PodSpec{
			Resources:  &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5")}},
			Containers: []v1.Container{{Name: "agent", Resources: memOnly}},
		}
		gotCPU := replacementPodRequests(podCPU, tmplCPU, map[string]v1.ResourceRequirements{"agent": memOnly})
		if cpu := gotCPU[v1.ResourceCPU]; cpu.Cmp(resource.MustParse("5")) != 0 {
			t.Errorf("replacement cpu = %s, want 5 (live 100m must not suppress pod-level CPU defaulting)", cpu.String())
		}
	})

	for _, tc := range []struct {
		name         string
		selfHeals    bool
		liveMemReq   string // optional memory request on the older running pod
		ctrMemReq    string // empty -> no container memory request in template -> defaults from 9Gi pod limit -> does not fit 8Gi node
		wantSkipped  int
		wantDisrupts int
	}{
		{"OnDelete_blocks_when_pod_limit_exceeds_node", false, "", "", 1, 0},
		{"RollingUpdate_blocks_when_pod_limit_exceeds_node", true, "", "", 1, 0},
		{"OnDelete_mixed_revision_blocks_when_live_mem_removed_from_template", false, "64Mi", "", 1, 0},
		{"RollingUpdate_mixed_revision_blocks_when_live_mem_removed_from_template", true, "64Mi", "", 1, 0},
		{"OnDelete_allows_when_container_request_below_pod_limit_fits", false, "64Mi", "1Gi", 0, 1},
		{"RollingUpdate_allows_when_container_request_below_pod_limit_fits", true, "64Mi", "1Gi", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desiredRes := cpuReq("2")
			if tc.ctrMemReq != "" {
				desiredRes = reqs(t, "2", tc.ctrMemReq)
			}
			desired := map[string]v1.ResourceRequirements{"agent": desiredRes}

			liveRes := cpuReq("100m")
			if tc.liveMemReq != "" {
				liveRes = reqs(t, "100m", tc.liveMemReq)
			}
			pod := makePod("ds-a", v1.PodRunning, nil, liveRes)
			pod.Spec.NodeName = "node-1"
			pod.Spec.Containers = []v1.Container{{Name: "agent", Resources: liveRes}}
			pod.Status.ContainerStatuses = []v1.ContainerStatus{{
				Name:      "agent",
				State:     v1.ContainerState{Running: &v1.ContainerStateRunning{}},
				Resources: nil, // unsupported node -> rejected -> fallback
			}}
			tmplCtrRes := cpuReq("2")
			if tc.ctrMemReq != "" {
				tmplCtrRes = reqs(t, "2", tc.ctrMemReq)
			}
			tmpl := &v1.PodSpec{
				Resources:  &v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceMemory: resource.MustParse("9Gi")}},
				Containers: []v1.Container{{Name: "agent", Resources: tmplCtrRes}},
			}

			disrupts := 0
			node := v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     v1.NodeStatus{Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi")}},
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case req.Method == "GET" && req.URL.Path == "/api/v1/namespaces/test/pods":
					w.Write(podListResponse([]v1.Pod{pod}))
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes/node-1":
					b, _ := json.Marshal(&node)
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/nodes":
					b, _ := json.Marshal(&v1.NodeList{Items: []v1.Node{node}})
					w.Write(b)
				case req.Method == "GET" && req.URL.Path == "/api/v1/pods":
					w.Write(podListResponse([]v1.Pod{pod}))
				case req.Method == "POST" && strings.HasSuffix(req.URL.Path, "/eviction"):
					disrupts++
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			rig := newResizeRig(t, server)
			rig.pastGrace("ds-a")
			fake := &fakeResizeTarget{
				selector:        rig.selector,
				namespace:       "test",
				clientset:       rig.client,
				nodeBound:       true,
				selfHeals:       func(context.Context) bool { return tc.selfHeals },
				templatePodSpec: tmpl,
				patcher: func(map[string]v1.ResourceRequirements) error {
					if tc.selfHeals {
						disrupts++
					}
					return nil
				},
			}
			r := &podResizer{
				resizeMode:     ResizeModeInPlaceOrRecreate,
				fallbackConfig: ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1, DisruptionMethod: FallbackDisruptionEviction},
				clock:          clock.RealClock{},
				clientset:      rig.client,
				tracker:        rig.tracker,
			}
			res, err := r.resizeRunningPods(context.Background(), fake, desired)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.FallbackSkippedNodeBound != tc.wantSkipped || disrupts != tc.wantDisrupts {
				t.Errorf("FallbackSkippedNodeBound=%d disrupts=%d, want %d/%d",
					res.FallbackSkippedNodeBound, disrupts, tc.wantSkipped, tc.wantDisrupts)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// resolveResizeMode tests
// ---------------------------------------------------------------------------

// discoveryServer serves /version and /api/v1. The first `failures` /version
// calls (or all of them, with failures < 0) return 500.
func discoveryServer(t *testing.T, failures int32, gitVersion string, hasResize bool) (*httptest.Server, *int32) {
	t.Helper()
	var calls int32
	writeJSON := func(w http.ResponseWriter, obj interface{}) {
		b, _ := json.Marshal(obj)
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/version":
			n := atomic.AddInt32(&calls, 1)
			if failures < 0 || n <= failures {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			writeJSON(w, &version.Info{GitVersion: gitVersion})
		case "/api/v1":
			resources := []metav1.APIResource{{Name: "pods", Namespaced: true, Kind: "Pod"}}
			if hasResize {
				resources = append(resources, metav1.APIResource{Name: "pods/resize", Namespaced: true, Kind: "Pod"})
			}
			writeJSON(w, &metav1.APIResourceList{GroupVersion: "v1", APIResources: resources})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

// TestResolveResizeMode covers F5: a transient discovery failure must not lock
// InPlaceOrRecreate into Recreate; only a definitive "unsupported" answer
// degrades it, and that answer is not retried.
func TestResolveResizeMode(t *testing.T) {
	fast := wait.Backoff{Duration: time.Millisecond, Factor: 1, Steps: 4}

	for _, tc := range []struct {
		name         string
		mode         ResizeMode
		failures     int32 // -1: always fail
		gitVersion   string
		hasResize    bool
		wantMode     ResizeMode
		wantErr      bool
		wantErrIs    error
		wantAttempts int32
	}{
		{name: "transient errors then supported", mode: ResizeModeInPlaceOrRecreate, failures: 2, gitVersion: "v1.34.0", hasResize: true,
			wantMode: ResizeModeInPlaceOrRecreate, wantAttempts: 3},
		{name: "discovery keeps failing: error, not degraded", mode: ResizeModeInPlaceOrRecreate, failures: -1, gitVersion: "v1.34.0", hasResize: true,
			wantErr: true, wantAttempts: 4},
		{name: "no subresource: degraded without retrying", mode: ResizeModeInPlaceOrRecreate, gitVersion: "v1.34.0", hasResize: false,
			wantMode: ResizeModeRecreate, wantAttempts: 1},
		{name: "1.32 server: degraded", mode: ResizeModeInPlaceOrRecreate, gitVersion: "v1.32.4-gke.100", hasResize: true,
			wantMode: ResizeModeRecreate, wantAttempts: 1},
		{name: "InPlace on unsupported cluster fails fast", mode: ResizeModeInPlace, gitVersion: "v1.34.0", hasResize: false,
			wantErr: true, wantErrIs: ErrResizeUnsupported, wantAttempts: 1},
		{name: "InPlace survives transient errors", mode: ResizeModeInPlace, failures: 1, gitVersion: "v1.33.1", hasResize: true,
			wantMode: ResizeModeInPlace, wantAttempts: 2},
		{name: "Recreate skips discovery", mode: ResizeModeRecreate, failures: -1,
			wantMode: ResizeModeRecreate, wantAttempts: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, calls := discoveryServer(t, tc.failures, tc.gitVersion, tc.hasResize)
			got, err := resolveResizeMode(newResizeTestClient(server), tc.mode, fast)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("mode=%s err=nil, want an error", got)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("err = %v, want errors.Is %v", err, tc.wantErrIs)
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != tc.wantMode {
					t.Errorf("mode = %s, want %s", got, tc.wantMode)
				}
			}
			if n := atomic.LoadInt32(calls); n != tc.wantAttempts {
				t.Errorf("/version calls = %d, want %d", n, tc.wantAttempts)
			}
		})
	}
}
