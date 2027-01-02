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

package autoscaler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/version"

	"github.com/kubernetes-sigs/cluster-proportional-vertical-autoscaler/pkg/autoscaler/k8sclient"
	clocktesting "k8s.io/utils/clock/testing"
)

const testNamespace = "default"

// These are controller-level integration tests: they stand up a mocked API
// server, build a real k8sClient + AutoScaler, run pollAPIServer, and assert on
// the API calls that result. They cover the wiring (discovery -> NewK8sClient ->
// pollAPIServer -> the right mutating calls per mode); detailed classification,
// tracker and patch-building behaviour is unit-tested in the k8sclient package.

// ---------------------------------------------------------------------------
// requestRecorder: thread-safe capture of the mutating API calls made during a
// poll. httptest serves each request on its own goroutine, so the mutex is
// required for -race correctness (it also gives the test goroutine a clean
// happens-before on the recorded data once pollAPIServer returns).
// ---------------------------------------------------------------------------

type recordedPatch struct {
	Path string
	Body []byte
}

type requestRecorder struct {
	mu              sync.Mutex
	templatePatches []recordedPatch
	resizePatches   []recordedPatch
	deletes         []string
	evictions       []string
}

func (r *requestRecorder) recordTemplatePatch(path string, body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.templatePatches = append(r.templatePatches, recordedPatch{Path: path, Body: body})
}

func (r *requestRecorder) recordResizePatch(path string, body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resizePatches = append(r.resizePatches, recordedPatch{Path: path, Body: body})
}

func (r *requestRecorder) recordDelete(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletes = append(r.deletes, path)
}

func (r *requestRecorder) recordEviction(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.evictions = append(r.evictions, path)
}

func (r *requestRecorder) templatePatched() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.templatePatches) > 0
}

func (r *requestRecorder) resizePatched() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.resizePatches) > 0
}

func (r *requestRecorder) deleteCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.deletes)
}

func (r *requestRecorder) evictionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.evictions)
}

func (r *requestRecorder) lastTemplatePatch() (recordedPatch, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.templatePatches) == 0 {
		return recordedPatch{}, false
	}
	return r.templatePatches[len(r.templatePatches)-1], true
}

func (r *requestRecorder) resizePatchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.resizePatches)
}

// resizedPodNames returns the pod names extracted from the recorded /resize
// patch paths (.../pods/<name>/resize).
func (r *requestRecorder) resizedPodNames() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.resizePatches))
	for _, p := range r.resizePatches {
		trimmed := strings.TrimSuffix(p.Path, "/resize")
		names = append(names, trimmed[strings.LastIndex(trimmed, "/")+1:])
	}
	return names
}

// ---------------------------------------------------------------------------
// Typed patch assertions: replace interface{} type-assertion ladders.
// ---------------------------------------------------------------------------

type containerPatch struct {
	Name      string                     `json:"name"`
	Resources apiv1.ResourceRequirements `json:"resources"`
}

// applyTemplatePatch merges a template patch body into the workload object so
// later GETs observe it, like the real API server would.
func applyTemplatePatch(target runtime.Object, body []byte) {
	var p struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []containerPatch `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return
	}
	setContainers := func(ctrs []apiv1.Container) {
		switch o := target.(type) {
		case *appsv1.Deployment:
			o.Spec.Template.Spec.Containers = ctrs
		case *appsv1.DaemonSet:
			o.Spec.Template.Spec.Containers = ctrs
		case *appsv1.StatefulSet:
			o.Spec.Template.Spec.Containers = ctrs
		case *appsv1.ReplicaSet:
			o.Spec.Template.Spec.Containers = ctrs
		}
	}
	var ctrs []apiv1.Container
	switch o := target.(type) {
	case *appsv1.Deployment:
		ctrs = o.Spec.Template.Spec.Containers
	case *appsv1.DaemonSet:
		ctrs = o.Spec.Template.Spec.Containers
	case *appsv1.StatefulSet:
		ctrs = o.Spec.Template.Spec.Containers
	case *appsv1.ReplicaSet:
		ctrs = o.Spec.Template.Spec.Containers
	default:
		return
	}
	for _, pc := range p.Spec.Template.Spec.Containers {
		for i := range ctrs {
			if ctrs[i].Name != pc.Name {
				continue
			}
			if len(pc.Resources.Requests) > 0 {
				if ctrs[i].Resources.Requests == nil {
					ctrs[i].Resources.Requests = apiv1.ResourceList{}
				}
				for k, v := range pc.Resources.Requests {
					ctrs[i].Resources.Requests[k] = v
				}
			}
			if len(pc.Resources.Limits) > 0 {
				if ctrs[i].Resources.Limits == nil {
					ctrs[i].Resources.Limits = apiv1.ResourceList{}
				}
				for k, v := range pc.Resources.Limits {
					ctrs[i].Resources.Limits[k] = v
				}
			}
		}
	}
	setContainers(ctrs)
}

// templatePatchContainers extracts spec.template.spec.containers from a workload
// template patch body.
func templatePatchContainers(t *testing.T, body []byte) []containerPatch {
	t.Helper()
	var p struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []containerPatch `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("unmarshal template patch: %v\nbody: %s", err, body)
	}
	return p.Spec.Template.Spec.Containers
}

// cpuRequest returns the CPU request of the named container, or "" if absent.
func cpuRequest(ctrs []containerPatch, name string) string {
	for _, c := range ctrs {
		if c.Name == name {
			return c.Resources.Requests.Cpu().String()
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// fakeCluster: declarative description of the mocked cluster state.
// ---------------------------------------------------------------------------

type fakeCluster struct {
	cores         []int          // CPU capacity (cores) per node
	target        runtime.Object // workload object served on GET and patched on PATCH
	pods          []apiv1.Pod    // pods returned by the pod LIST
	hasResize     bool           // whether discovery advertises the pods/resize subresource
	serverVersion string         // GitVersion reported by /version (defaults to v1.34.0)
	templateDeny  bool           // template PATCH fails with 403 (e.g. RBAC missing patch)
	// foreignRS names ReplicaSets that look like the Deployment target's
	// (name "<deployment>-<hash>") but are controlled by something else.
	// Every other ReplicaSet GET is answered as owned by the target.
	foreignRS map[string]bool
}

func ctr(name, cpu string) apiv1.Container {
	return apiv1.Container{
		Name: name,
		Resources: apiv1.ResourceRequirements{
			Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse(cpu)},
		},
	}
}

// targetUID is the deterministic UID assigned to a built workload, so a pod's
// controller ownerRef can reference it (DaemonSet/StatefulSet/ReplicaSet
// ownership is matched by UID).
func targetUID(name string) types.UID { return types.UID(name + "-uid") }

func podTemplateSpec(containers ...apiv1.Container) apiv1.PodTemplateSpec {
	return apiv1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
		Spec:       apiv1.PodSpec{Containers: containers},
	}
}

func deployment(name string, containers ...apiv1.Container) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: targetUID(name)},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
			Template: podTemplateSpec(containers...),
		},
	}
}

func daemonset(name string, strategy appsv1.DaemonSetUpdateStrategyType, containers ...apiv1.Container) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: targetUID(name)},
		Spec: appsv1.DaemonSetSpec{
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: strategy},
			Template:       podTemplateSpec(containers...),
		},
	}
}

func statefulset(name string, strategy appsv1.StatefulSetUpdateStrategyType, containers ...apiv1.Container) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: targetUID(name)},
		Spec: appsv1.StatefulSetSpec{
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: strategy},
			Template:       podTemplateSpec(containers...),
		},
	}
}

func replicaset(name string, containers ...apiv1.Container) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: targetUID(name)},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
			Template: podTemplateSpec(containers...),
		},
	}
}

func controllerRef(kind, name string) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{Kind: kind, Name: name, Controller: &controller}
}

// ownedPod builds a Running pod controlled by the given ReplicaSet and labelled
// so it matches the workload selector.
func ownedPod(name, rsName string, container apiv1.Container, conds ...apiv1.PodCondition) apiv1.Pod {
	ref := controllerRef("ReplicaSet", rsName)
	ref.UID = targetUID(rsName)
	return apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       testNamespace,
			UID:             types.UID(name),
			Labels:          map[string]string{"app": "test"},
			OwnerReferences: []metav1.OwnerReference{ref},
		},
		Spec:   apiv1.PodSpec{Containers: []apiv1.Container{container}},
		Status: apiv1.PodStatus{Phase: apiv1.PodRunning, Conditions: conds},
	}
}

// directlyOwnedPod builds a Running pod whose controller ownerRef points at the
// given workload (DaemonSet/StatefulSet/ReplicaSet ownership is matched by UID).
func directlyOwnedPod(t *testing.T, name string, target runtime.Object, container apiv1.Container, conds ...apiv1.PodCondition) apiv1.Pod {
	t.Helper()
	kind, _, tname := targetInfo(t, target)
	controller := true
	return apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			UID:       types.UID(name),
			Labels:    map[string]string{"app": "test"},
			OwnerReferences: []metav1.OwnerReference{{
				Kind:       kind,
				Name:       tname,
				UID:        targetUID(tname),
				Controller: &controller,
			}},
		},
		Spec:   apiv1.PodSpec{Containers: []apiv1.Container{container}},
		Status: apiv1.PodStatus{Phase: apiv1.PodRunning, Conditions: conds},
	}
}

// targetInfo returns (kind, resourcePlural, name) for the workload object.
func targetInfo(t *testing.T, obj runtime.Object) (kind, resourcePlural, name string) {
	t.Helper()
	switch o := obj.(type) {
	case *appsv1.Deployment:
		return "Deployment", "deployments", o.Name
	case *appsv1.DaemonSet:
		return "DaemonSet", "daemonsets", o.Name
	case *appsv1.StatefulSet:
		return "StatefulSet", "statefulsets", o.Name
	case *appsv1.ReplicaSet:
		return "ReplicaSet", "replicasets", o.Name
	default:
		t.Fatalf("unsupported target type %T", obj)
		return "", "", ""
	}
}

func (fc fakeCluster) targetRef(t *testing.T) string {
	kind, _, name := targetInfo(t, fc.target)
	return strings.ToLower(kind) + "/" + name
}

// handler builds the mock API server handler from the cluster state and routes
// mutating calls into rec.
func (fc fakeCluster) handler(t *testing.T, rec *requestRecorder) http.HandlerFunc {
	_, resourcePlural, name := targetInfo(t, fc.target)
	targetPath := "/apis/apps/v1/namespaces/" + testNamespace + "/" + resourcePlural + "/" + name
	podsPath := "/api/v1/namespaces/" + testNamespace + "/pods"

	writeJSON := func(w http.ResponseWriter, code int, obj interface{}) {
		b, _ := json.Marshal(obj)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		w.Write(b)
	}

	return func(w http.ResponseWriter, req *http.Request) {
		t.Logf("mock %s %s", req.Method, req.URL.Path)
		if req.Method == http.MethodPatch {
			if fm := req.URL.Query().Get("fieldManager"); fm != k8sclient.FieldManager {
				t.Errorf("PATCH %s with fieldManager %q, want %q", req.URL.Path, fm, k8sclient.FieldManager)
			}
		}

		// --- discovery ---
		if req.URL.Path == "/version" {
			v := fc.serverVersion
			if v == "" {
				v = "v1.34.0" // default: in-place resize supported
			}
			writeJSON(w, http.StatusOK, &utilversion.Info{GitVersion: v})
			return
		}
		switch req.URL.Path {
		case "/api":
			writeJSON(w, http.StatusOK, &metav1.APIVersions{Versions: []string{"v1"}})
			return
		case "/api/v1":
			resources := []metav1.APIResource{
				{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: []string{"list", "get", "patch", "delete"}},
				{Name: "pods/eviction", Namespaced: true, Kind: "Eviction", Verbs: []string{"create"}},
				{Name: "nodes", Namespaced: false, Kind: "Node", Verbs: []string{"list"}},
			}
			if fc.hasResize {
				resources = append(resources, metav1.APIResource{Name: "pods/resize", Namespaced: true, Kind: "Pod", Verbs: []string{"patch"}})
			}
			writeJSON(w, http.StatusOK, &metav1.APIResourceList{GroupVersion: "v1", APIResources: resources})
			return
		case "/apis":
			writeJSON(w, http.StatusOK, &metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:             "apps",
				Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}},
				PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"},
			}}})
			return
		case "/apis/apps/v1":
			writeJSON(w, http.StatusOK, &metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{
					{Name: "deployments", Namespaced: true, Kind: "Deployment"},
					{Name: "daemonsets", Namespaced: true, Kind: "DaemonSet"},
					{Name: "statefulsets", Namespaced: true, Kind: "StatefulSet"},
					{Name: "replicasets", Namespaced: true, Kind: "ReplicaSet"},
				},
			})
			return
		}

		// --- nodes list (cluster size) ---
		if req.Method == http.MethodGet && req.URL.Path == "/api/v1/nodes" {
			items := make([]apiv1.Node, 0, len(fc.cores))
			for _, c := range fc.cores {
				items = append(items, apiv1.Node{Status: apiv1.NodeStatus{
					Capacity: apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewQuantity(int64(c), resource.DecimalSI)},
				}})
			}
			writeJSON(w, http.StatusOK, &apiv1.NodeList{Items: items})
			return
		}

		// --- target GET / template PATCH ---
		if req.URL.Path == targetPath {
			switch req.Method {
			case http.MethodGet:
				writeJSON(w, http.StatusOK, fc.target)
			case http.MethodPatch:
				body, _ := io.ReadAll(req.Body)
				rec.recordTemplatePatch(req.URL.Path, body)
				if fc.templateDeny {
					writeJSON(w, http.StatusForbidden, &metav1.Status{
						TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
						Status:   metav1.StatusFailure, Reason: metav1.StatusReasonForbidden, Code: http.StatusForbidden,
					})
					return
				}
				applyTemplatePatch(fc.target, body)
				writeJSON(w, http.StatusOK, fc.target)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}

		// --- ReplicaSet GET (Deployment ownership check) ---
		rsPrefix := "/apis/apps/v1/namespaces/" + testNamespace + "/replicasets/"
		if req.Method == http.MethodGet && strings.HasPrefix(req.URL.Path, rsPrefix) {
			rsName := strings.TrimPrefix(req.URL.Path, rsPrefix)
			owner := controllerRef("Deployment", name)
			owner.UID = targetUID(name)
			if fc.foreignRS[rsName] {
				owner = controllerRef("Rollout", name)
				owner.UID = "someone-else"
			}
			rs := &appsv1.ReplicaSet{
				TypeMeta: metav1.TypeMeta{Kind: "ReplicaSet", APIVersion: "apps/v1"},
				ObjectMeta: metav1.ObjectMeta{
					Name:            rsName,
					Namespace:       testNamespace,
					UID:             targetUID(rsName),
					OwnerReferences: []metav1.OwnerReference{owner},
				},
			}
			if dep, ok := fc.target.(*appsv1.Deployment); ok {
				rs.Spec.Template = dep.Spec.Template
			}
			writeJSON(w, http.StatusOK, rs)
			return
		}

		// --- pod LIST ---
		if req.Method == http.MethodGet && req.URL.Path == podsPath {
			writeJSON(w, http.StatusOK, &apiv1.PodList{Items: fc.pods})
			return
		}

		// --- pod resize / eviction / delete ---
		if strings.HasPrefix(req.URL.Path, podsPath+"/") {
			switch {
			case req.Method == http.MethodPatch && strings.HasSuffix(req.URL.Path, "/resize"):
				body, _ := io.ReadAll(req.Body)
				rec.recordResizePatch(req.URL.Path, body)
				writeJSON(w, http.StatusOK, struct{}{})
				return
			case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/eviction"):
				rec.recordEviction(req.URL.Path)
				writeJSON(w, http.StatusCreated, struct{}{})
				return
			case req.Method == http.MethodDelete:
				rec.recordDelete(req.URL.Path)
				writeJSON(w, http.StatusOK, struct{}{})
				return
			}
		}

		t.Logf("mock 404 %s %s", req.Method, req.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

// ---------------------------------------------------------------------------
// scenario + runPoll: one-call harness that absorbs all the setup boilerplate.
// ---------------------------------------------------------------------------

type scenario struct {
	cluster    fakeCluster
	mode       k8sclient.ResizeMode
	fallback   k8sclient.ResizeFallbackConfig
	config     string // ScaleConfig JSON
	dryRun     bool
	onConflict k8sclient.ConflictPolicy // "" = yield
	cycles     int                      // number of pollAPIServer calls; defaults to 1
	advance    time.Duration            // resizer-clock step applied before each cycle after the first
}

// runPoll stands up the mock server, builds a real k8sClient + AutoScaler from
// the scenario, runs pollAPIServer the requested number of cycles, and returns
// the recorder plus the last poll error.
func runPoll(t *testing.T, s scenario) (*requestRecorder, error) {
	t.Helper()
	if s.cycles == 0 {
		s.cycles = 1
	}

	rec := &requestRecorder{}
	server := httptest.NewServer(s.cluster.handler(t, rec))
	defer server.Close()

	// The resizer clock drives the fallback grace period. A fake clock makes
	// multi-cycle fallback deterministic: a stuck pod is tracked on the first
	// cycle, then the clock is advanced past the grace period before the next.
	resizerClock := clocktesting.NewFakeClock(time.Now())

	kubeconfig := writeTempKubeconfig(t, server.URL)
	client, err := k8sclient.NewK8sClient(testNamespace, s.cluster.targetRef(t), kubeconfig, s.dryRun, s.mode, s.fallback, s.onConflict, resizerClock)
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}

	cfg := ScaleConfig{}
	if err := json.Unmarshal([]byte(s.config), &cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}

	as := &AutoScaler{
		k8sClient:     client,
		defaultConfig: cfg,
		pollPeriod:    5 * time.Second,
		clock:         clocktesting.NewFakeClock(time.Now()),
		stopCh:        make(chan struct{}),
	}

	var pollErr error
	for i := 0; i < s.cycles; i++ {
		if i > 0 && s.advance > 0 {
			resizerClock.Step(s.advance)
		}
		if pollErr = as.pollAPIServer(context.Background()); pollErr != nil {
			break
		}
	}
	return rec, pollErr
}

// writeTempKubeconfig writes a minimal kubeconfig that points at the mock server
// so NewK8sClient can be initialised outside a cluster.
func writeTempKubeconfig(t *testing.T, serverURL string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	content := `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: ` + serverURL + `
    insecure-skip-tls-verify: true
  name: mock
contexts:
- context:
    cluster: mock
  name: mock
current-context: mock
`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return path
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestPollAPIServer(t *testing.T) {
	// base 10m + step 1m per core; 4 nodes / 7 cores -> 17m desired.
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	standardCores := []int{2, 2, 2, 1}

	standardCluster := func() fakeCluster {
		return fakeCluster{
			cores:     standardCores,
			target:    deployment("test-dep", ctr("main", "10m")),
			pods:      []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "10m"))},
			hasResize: true,
		}
	}

	// In-place resize of a pod owned directly by a non-Deployment workload; used
	// to exercise selector/UID/ownership wiring per target kind.
	dsTarget := daemonset("test-ds", appsv1.RollingUpdateDaemonSetStrategyType, ctr("main", "10m"))
	ssTarget := statefulset("test-ss", appsv1.RollingUpdateStatefulSetStrategyType, ctr("main", "10m"))
	rsTarget := replicaset("test-rs", ctr("main", "10m"))

	kindCluster := func(target runtime.Object, podName string) fakeCluster {
		return fakeCluster{
			cores:     standardCores,
			target:    target,
			pods:      []apiv1.Pod{directlyOwnedPod(t, podName, target, ctr("main", "10m"))},
			hasResize: true,
		}
	}

	assertResizedNoTemplate := func(t *testing.T, rec *requestRecorder) {
		if !rec.resizePatched() {
			t.Fatal("pod was not resized via /resize")
		}
		if rec.templatePatched() {
			t.Error("template was patched unexpectedly in InPlace mode")
		}
	}

	cases := []struct {
		name     string
		scenario scenario
		assert   func(t *testing.T, rec *requestRecorder)
	}{
		{
			name:     "recreate mode patches the template with computed resources",
			scenario: scenario{cluster: standardCluster(), mode: k8sclient.ResizeModeRecreate, config: baseConfig},
			assert: func(t *testing.T, rec *requestRecorder) {
				if !rec.templatePatched() {
					t.Fatal("deployment template was NOT patched in Recreate mode")
				}
				if rec.resizePatched() {
					t.Error("unexpected /resize call in Recreate mode")
				}
				p, _ := rec.lastTemplatePatch()
				ctrs := templatePatchContainers(t, p.Body)
				if len(ctrs) != 1 || ctrs[0].Name != "main" {
					t.Fatalf("expected patch for container [main], got %+v", ctrs)
				}
				if cpu := cpuRequest(ctrs, "main"); cpu != "17m" {
					t.Errorf("patched CPU request = %q, want 17m", cpu)
				}
			},
		},
		{
			name:     "in-place mode resizes the pod and leaves the template untouched",
			scenario: scenario{cluster: standardCluster(), mode: k8sclient.ResizeModeInPlace, config: baseConfig},
			assert:   assertResizedNoTemplate,
		},
		{
			name:     "dry-run performs no mutating calls",
			scenario: scenario{cluster: standardCluster(), mode: k8sclient.ResizeModeInPlace, config: baseConfig, dryRun: true},
			assert: func(t *testing.T, rec *requestRecorder) {
				if rec.resizePatched() {
					t.Error("dry-run issued a /resize")
				}
				if rec.templatePatched() {
					t.Error("dry-run patched the template")
				}
				if rec.deleteCount() != 0 || rec.evictionCount() != 0 {
					t.Error("dry-run disrupted pods")
				}
			},
		},
		{
			name:     "dry-run in Recreate mode applies no template patch",
			scenario: scenario{cluster: standardCluster(), mode: k8sclient.ResizeModeRecreate, config: baseConfig, dryRun: true},
			assert: func(t *testing.T, rec *requestRecorder) {
				if rec.templatePatched() {
					t.Error("dry-run patched the template in Recreate mode")
				}
				if rec.resizePatched() || rec.deleteCount() != 0 || rec.evictionCount() != 0 {
					t.Error("dry-run mutated pods")
				}
			},
		},
		{
			name: "dry-run in InPlaceOrRecreate applies nothing even past the grace period",
			scenario: scenario{
				cluster: fakeCluster{
					cores:  standardCores,
					target: deployment("test-dep", ctr("main", "10m")),
					pods: []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "17m"),
						apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible})},
					hasResize: true,
				},
				mode:     k8sclient.ResizeModeInPlaceOrRecreate,
				fallback: k8sclient.ResizeFallbackConfig{GracePeriod: 5 * time.Minute, MaxPodsPerCycle: 1},
				config:   baseConfig,
				dryRun:   true,
				cycles:   2,
				advance:  6 * time.Minute,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				if rec.templatePatched() {
					t.Error("dry-run triggered the fallback template patch")
				}
				if rec.resizePatched() || rec.deleteCount() != 0 || rec.evictionCount() != 0 {
					t.Error("dry-run mutated pods")
				}
			},
		},
		{
			name: "foreign pod is skipped, owned pod is resized",
			scenario: scenario{
				cluster: fakeCluster{
					cores:  standardCores,
					target: deployment("test-dep", ctr("main", "10m")),
					pods: []apiv1.Pod{
						ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "10m")),
						ownedPod("foreign-pod", "other-rs", ctr("main", "10m")),
					},
					hasResize: true,
					foreignRS: map[string]bool{"other-rs": true},
				},
				mode:   k8sclient.ResizeModeInPlace,
				config: baseConfig,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				if got := rec.resizePatchCount(); got != 1 {
					t.Fatalf("resize patch count = %d, want 1 (only the owned pod)", got)
				}
				if names := rec.resizedPodNames(); len(names) != 1 || names[0] != "test-dep-abc-def" {
					t.Errorf("resized pods = %v, want [test-dep-abc-def]", names)
				}
			},
		},
		{
			name: "InPlaceOrRecreate degrades to Recreate when pods/resize is absent",
			scenario: scenario{
				cluster: fakeCluster{
					cores:     standardCores,
					target:    deployment("test-dep", ctr("main", "10m")),
					pods:      []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "10m"))},
					hasResize: false,
				},
				mode:   k8sclient.ResizeModeInPlaceOrRecreate,
				config: baseConfig,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				if !rec.templatePatched() {
					t.Fatal("expected a template patch after degrading to Recreate")
				}
				if rec.resizePatched() {
					t.Error("unexpected /resize after degradation")
				}
			},
		},
		{
			name:     "in-place resizes a DaemonSet pod",
			scenario: scenario{cluster: kindCluster(dsTarget, "test-ds-pod"), mode: k8sclient.ResizeModeInPlace, config: baseConfig},
			assert:   assertResizedNoTemplate,
		},
		{
			name:     "in-place resizes a StatefulSet pod",
			scenario: scenario{cluster: kindCluster(ssTarget, "test-ss-pod"), mode: k8sclient.ResizeModeInPlace, config: baseConfig},
			assert:   assertResizedNoTemplate,
		},
		{
			name:     "in-place resizes a ReplicaSet pod and patches its template (non-self-healing)",
			scenario: scenario{cluster: kindCluster(rsTarget, "test-rs-pod"), mode: k8sclient.ResizeModeInPlace, config: baseConfig},
			assert: func(t *testing.T, rec *requestRecorder) {
				if !rec.resizePatched() {
					t.Fatal("pod was not resized via /resize")
				}
				if !rec.templatePatched() {
					t.Error("non-self-healing target template should be patched so new pods start at the right size")
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := runPoll(t, tc.scenario)
			if err != nil {
				t.Fatalf("pollAPIServer: %v", err)
			}
			tc.assert(t, rec)
		})
	}
}

// TestPollAPIServer_Fallback covers the InPlaceOrRecreate fallback end-to-end.
// Each case runs two cycles: the first tracks a stuck pod (age below grace, no
// action), then the resizer clock is advanced past the grace period so the
// second cycle takes the fallback path.
func TestPollAPIServer_Fallback(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	standardCores := []int{2, 2, 2, 1}
	const grace = 5 * time.Minute

	// A stuck pod: spec already at the desired 17m (cpvpa resized it on an
	// earlier cycle) but the kubelet reports the resize as Infeasible, so no
	// /resize is issued and it accumulates toward the fallback.
	stuck := apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible}

	dsTarget := daemonset("test-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("main", "10m"))
	rsTarget := replicaset("test-rs", ctr("main", "10m"))

	cases := []struct {
		name     string
		scenario scenario
		assert   func(t *testing.T, rec *requestRecorder)
	}{
		{
			name: "self-healing target: stuck pod triggers a template rollout, no disruption",
			scenario: scenario{
				cluster: fakeCluster{
					cores:     standardCores,
					target:    deployment("test-dep", ctr("main", "10m")),
					pods:      []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "17m"), stuck)},
					hasResize: true,
				},
				mode:     k8sclient.ResizeModeInPlaceOrRecreate,
				fallback: k8sclient.ResizeFallbackConfig{GracePeriod: grace, MaxPodsPerCycle: 1},
				config:   baseConfig,
				cycles:   2,
				advance:  grace + time.Minute,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				if !rec.templatePatched() {
					t.Fatal("expected a template rollout for the stuck self-healing pod")
				}
				if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
					t.Error("self-healing target must not be disrupted directly")
				}
				if rec.resizePatched() {
					t.Error("pod already at desired spec; no /resize expected")
				}
			},
		},
		{
			name: "node-bound target (OnDelete DaemonSet): Infeasible pod is left alone",
			scenario: scenario{
				cluster: fakeCluster{
					cores:     standardCores,
					target:    dsTarget,
					pods:      []apiv1.Pod{directlyOwnedPod(t, "test-ds-pod", dsTarget, ctr("main", "17m"), stuck)},
					hasResize: true,
				},
				mode:     k8sclient.ResizeModeInPlaceOrRecreate,
				fallback: k8sclient.ResizeFallbackConfig{GracePeriod: grace, MaxPodsPerCycle: 1, DisruptionMethod: k8sclient.FallbackDisruptionEviction},
				config:   baseConfig,
				cycles:   2,
				advance:  grace + time.Minute,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				// DaemonSet pods are recreated on the same node, so disrupting a
				// pod the kubelet says cannot fit would only replace a working
				// agent with a Pending twin.
				if rec.evictionCount() != 0 {
					t.Errorf("eviction count = %d, want 0", rec.evictionCount())
				}
				if rec.deleteCount() != 0 {
					t.Errorf("delete count = %d, want 0", rec.deleteCount())
				}
			},
		},
		{
			name: "non-self-healing target (ReplicaSet): stuck pod is deleted",
			scenario: scenario{
				cluster: fakeCluster{
					cores:     standardCores,
					target:    rsTarget,
					pods:      []apiv1.Pod{directlyOwnedPod(t, "test-rs-pod", rsTarget, ctr("main", "17m"), stuck)},
					hasResize: true,
				},
				mode:     k8sclient.ResizeModeInPlaceOrRecreate,
				fallback: k8sclient.ResizeFallbackConfig{GracePeriod: grace, MaxPodsPerCycle: 1, DisruptionMethod: k8sclient.FallbackDisruptionDelete},
				config:   baseConfig,
				cycles:   2,
				advance:  grace + time.Minute,
			},
			assert: func(t *testing.T, rec *requestRecorder) {
				if rec.deleteCount() != 1 {
					t.Errorf("delete count = %d, want 1", rec.deleteCount())
				}
				if rec.evictionCount() != 0 {
					t.Errorf("eviction count = %d, want 0 (delete configured)", rec.evictionCount())
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := runPoll(t, tc.scenario)
			if err != nil {
				t.Fatalf("pollAPIServer: %v", err)
			}
			tc.assert(t, rec)
		})
	}
}

// TestPollAPIServer_OldClusterDegradesToRecreate verifies the server-version
// gate: on a 1.32 cluster (alpha resize API, no PodResizePending/InProgress
// conditions) NewK8sClient degrades InPlaceOrRecreate to Recreate instead of
// driving resizes the kubelet can never report on. InPlace mode stays strict
// and fails at startup.
func TestPollAPIServer_OldClusterDegradesToRecreate(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`

	cluster := fakeCluster{
		cores:         []int{2, 2, 2, 1},
		target:        deployment("test-dep", ctr("main", "10m")),
		pods:          []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "10m"))},
		hasResize:     true,
		serverVersion: "v1.32.4",
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlaceOrRecreate, config: baseConfig})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	if rec.resizePatched() {
		t.Error("no /resize call expected after degradation to Recreate")
	}
	if !rec.templatePatched() {
		t.Fatal("template should be patched in Recreate mode")
	}
	p, _ := rec.lastTemplatePatch()
	ctrs := templatePatchContainers(t, p.Body)
	if cpu := cpuRequest(ctrs, "main"); cpu != "17m" {
		t.Errorf("patched CPU request = %q, want 17m", cpu)
	}
}

// TestPollAPIServer_RequestAboveLimit pins the request-above-limit guard
// end-to-end: a config
// that would scale a request past the container's fixed limit must send no
// PATCH at all — the pod-level precheck rejects the resize locally, and the
// fallback's template patch refuses to ship an Invalid (request > limit)
// template — while the pods still accumulate toward (unusable) recreation.
func TestPollAPIServer_RequestAboveLimit(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	const grace = 5 * time.Minute

	limited := apiv1.Container{
		Name: "main",
		Resources: apiv1.ResourceRequirements{
			Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("10m")},
			Limits:   apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("15m")},
		},
	}
	stuck := apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible}

	cluster := fakeCluster{
		cores:     []int{2, 2, 2, 1}, // 7 cores -> desired request 17m > 15m limit
		target:    deployment("test-dep", limited),
		pods:      []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", limited, stuck)},
		hasResize: true,
	}
	rec, err := runPoll(t, scenario{
		cluster:  cluster,
		mode:     k8sclient.ResizeModeInPlaceOrRecreate,
		fallback: k8sclient.ResizeFallbackConfig{GracePeriod: grace, MaxPodsPerCycle: 1},
		config:   baseConfig,
		cycles:   2,
		advance:  grace + time.Minute,
	})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	if rec.resizePatched() {
		t.Error("request above limit must not be sent to /resize")
	}
	if rec.templatePatched() {
		t.Error("request above limit must not be shipped into the template")
	}
	if rec.deleteCount() != 0 || rec.evictionCount() != 0 {
		t.Error("pods must not be recreated when the resize itself is impossible")
	}
}

// TestPollAPIServer_PausedOrPartitionedTargetsLeftAlone verifies that cpvpa
// never touches the template of a paused Deployment (it would roll every pod
// on resume) or a partitioned StatefulSet (it would roll the ordinals at or
// above the partition right away), and that the fallback doesn't disrupt
// their stuck pods: the controller would recreate them from the old template,
// at the old size, and they would be disrupted again every grace period.
// Covers both in-place modes; live pods are still resized in place.
func TestPollAPIServer_PausedOrPartitionedTargetsLeftAlone(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	const grace = 5 * time.Minute
	stuck := apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible}

	paused := func() fakeCluster {
		dep := deployment("test-dep", ctr("main", "10m"))
		dep.Spec.Paused = true
		return fakeCluster{
			cores:     []int{2, 2, 2, 1},
			target:    dep,
			pods:      []apiv1.Pod{ownedPod("test-dep-abc-def", "test-dep-abc", ctr("main", "17m"), stuck)},
			hasResize: true,
		}
	}
	partitioned := func() fakeCluster {
		partition := int32(2)
		ss := statefulset("test-ss", appsv1.RollingUpdateStatefulSetStrategyType, ctr("main", "10m"))
		ss.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: &partition}
		return fakeCluster{
			cores:     []int{2, 2, 2, 1},
			target:    ss,
			pods:      []apiv1.Pod{directlyOwnedPod(t, "test-ss-pod", ss, ctr("main", "17m"), stuck)},
			hasResize: true,
		}
	}
	for _, target := range []struct {
		name    string
		cluster func() fakeCluster
	}{{"paused Deployment", paused}, {"partitioned StatefulSet", partitioned}} {
		for _, mode := range []k8sclient.ResizeMode{k8sclient.ResizeModeInPlace, k8sclient.ResizeModeInPlaceOrRecreate} {
			t.Run(target.name+"/"+string(mode), func(t *testing.T) {
				rec, err := runPoll(t, scenario{
					cluster:  target.cluster(),
					mode:     mode,
					fallback: k8sclient.ResizeFallbackConfig{GracePeriod: grace, MaxPodsPerCycle: 1, DisruptionMethod: k8sclient.FallbackDisruptionEviction},
					config:   baseConfig,
					cycles:   3,
					advance:  grace + time.Minute,
				})
				if err != nil {
					t.Fatalf("pollAPIServer: %v", err)
				}
				if rec.templatePatched() {
					t.Error("template must not be patched (it would roll pods on resume / above the partition)")
				}
				if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
					t.Errorf("evictions=%d deletes=%d, want 0/0 (the pod would come back at the old size)",
						rec.evictionCount(), rec.deleteCount())
				}
			})
		}
	}
}

// TestPollAPIServer_InPlacePatchesTemplateForNonSelfHealing verifies that an
// OnDelete DaemonSet never rolls its pods, so in InPlace mode cpvpa patches
// the template (once — later cycles are no-ops) to make every pod created
// after the patch start at the right size.
func TestPollAPIServer_InPlacePatchesTemplateForNonSelfHealing(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`

	dsTarget := daemonset("test-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("main", "10m"))
	cluster := fakeCluster{
		cores:     []int{2, 2, 2, 1},
		target:    dsTarget,
		pods:      []apiv1.Pod{directlyOwnedPod(t, "test-ds-pod", dsTarget, ctr("main", "10m"))},
		hasResize: true,
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlace, config: baseConfig, cycles: 2})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	if got := len(rec.templatePatches); got != 1 {
		t.Errorf("template patch count = %d, want 1 (patched once, then a no-op)", got)
	}
	if !rec.resizePatched() {
		t.Error("live pod should still be resized via /resize")
	}
}

// TestPollAPIServer_InPlaceTemplateFailureDoesNotBlockResize verifies that a
// failed template patch on a non-self-healing target (here a 403) is reported
// as the poll error but does not stop the live pods from being resized.
func TestPollAPIServer_InPlaceTemplateFailureDoesNotBlockResize(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`

	dsTarget := daemonset("test-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("main", "10m"))
	cluster := fakeCluster{
		cores:        []int{2, 2, 2, 1},
		target:       dsTarget,
		pods:         []apiv1.Pod{directlyOwnedPod(t, "test-ds-pod", dsTarget, ctr("main", "10m"))},
		hasResize:    true,
		templateDeny: true,
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlace, config: baseConfig})
	if err == nil || !strings.Contains(err.Error(), "template patch") {
		t.Errorf("poll error = %v, want the template patch failure reported", err)
	}
	if !rec.resizePatched() {
		t.Error("live pod should still be resized via /resize despite the template failure")
	}
}

// TestPollAPIServer_DeploymentOwnershipByUID verifies that a pod whose
// ReplicaSet matches the Deployment's naming convention but is controlled by
// something else (here an Argo Rollout of the same name) is neither resized
// nor recreated; the Deployment's own pod still is resized.
func TestPollAPIServer_DeploymentOwnershipByUID(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	cluster := fakeCluster{
		cores:  []int{2, 2, 2, 1},
		target: deployment("web", ctr("main", "10m")),
		pods: []apiv1.Pod{
			ownedPod("web-abc12-mine", "web-abc12", ctr("main", "10m")),
			ownedPod("web-xyz89-foreign", "web-xyz89", ctr("main", "10m")),
		},
		hasResize: true,
		foreignRS: map[string]bool{"web-xyz89": true},
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlaceOrRecreate, config: baseConfig})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	got := rec.resizedPodNames()
	if len(got) != 1 || got[0] != "web-abc12-mine" {
		t.Errorf("resized pods = %v, want [web-abc12-mine] (the foreign ReplicaSet's pod must be skipped)", got)
	}
}

// TestPollAPIServer_DeploymentAdoptedReplicaSetResized verifies that pods
// controlled by an adopted ReplicaSet whose name does not follow the
// "<deployment>-<hash>" convention are still discovered and resized, while a
// foreign ReplicaSet matching the naming convention remains excluded.
func TestPollAPIServer_DeploymentAdoptedReplicaSetResized(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m","step":"1m","coresPerStep":1}}}}`
	cluster := fakeCluster{
		cores:  []int{2, 2, 2, 1},
		target: deployment("web", ctr("main", "10m")),
		pods: []apiv1.Pod{
			ownedPod("legacy-api-abc12-1", "legacy-api-abc12", ctr("main", "10m")),
			ownedPod("legacy-api-abc12-2", "legacy-api-abc12", ctr("main", "10m")),
			ownedPod("web-xyz89-foreign", "web-xyz89", ctr("main", "10m")),
		},
		hasResize: true,
		foreignRS: map[string]bool{"web-xyz89": true},
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlace, config: baseConfig})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	got := rec.resizedPodNames()
	if len(got) != 2 || got[0] != "legacy-api-abc12-1" || got[1] != "legacy-api-abc12-2" {
		t.Errorf("resized pods = %v, want [legacy-api-abc12-1 legacy-api-abc12-2]", got)
	}
}

// TestPollAPIServer_ScaleDownToTemplateEvictsStuckPod verifies 1.1 end-to-end:
// when a Deployment's template and active ReplicaSet already carry the desired
// size (e.g. after scaling up in-place and scaling back down to base) and a pod
// is stuck past grace, cpvpa evicts only the stuck pod without patching the
// Deployment template or rolling healthy siblings.
func TestPollAPIServer_ScaleDownToTemplateEvictsStuckPod(t *testing.T) {
	// base 10m with no step -> desired is 10m, matching the Deployment template.
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"10m"}}}}`
	replicas := int32(2)
	dep := deployment("web", ctr("main", "10m"))
	dep.Spec.Replicas = &replicas
	dep.Generation = 1
	dep.Status = appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 2, UpdatedReplicas: 2}

	ready := apiv1.PodCondition{Type: apiv1.PodReady, Status: apiv1.ConditionTrue}
	desiredRes := apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("10m")}}
	oldRes := apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("500m")}}

	podOK := ownedPod("web-abc12-ok", "web-abc12", ctr("main", "10m"), ready)
	podOK.Status.ContainerStatuses = []apiv1.ContainerStatus{{
		Name: "main", State: apiv1.ContainerState{Running: &apiv1.ContainerStateRunning{}}, Resources: &desiredRes,
	}}
	podStuck := ownedPod("web-abc12-stuck", "web-abc12", ctr("main", "10m"), ready,
		apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible})
	podStuck.Status.ContainerStatuses = []apiv1.ContainerStatus{{
		Name: "main", State: apiv1.ContainerState{Running: &apiv1.ContainerStateRunning{}}, Resources: &oldRes,
	}}

	cluster := fakeCluster{
		cores:     []int{2},
		target:    dep,
		pods:      []apiv1.Pod{podOK, podStuck},
		hasResize: true,
	}
	fallback := k8sclient.ResizeFallbackConfig{
		GracePeriod:      5 * time.Minute,
		MaxPodsPerCycle:  1,
		DisruptionMethod: k8sclient.FallbackDisruptionEviction,
	}
	rec, err := runPoll(t, scenario{
		cluster:  cluster,
		mode:     k8sclient.ResizeModeInPlaceOrRecreate,
		fallback: fallback,
		config:   baseConfig,
		cycles:   2,
		advance:  6 * time.Minute,
	})
	if err != nil {
		t.Fatalf("pollAPIServer: %v", err)
	}
	if rec.templatePatched() {
		t.Errorf("template was patched, want no template patch (template already at desired)")
	}
	if rec.evictionCount() != 1 {
		t.Errorf("evictions = %d, want 1 (stuck pod must be evicted directly)", rec.evictionCount())
	}
}

// TestPollAPIServer_UnknownContainerRejected verifies 1.5 end-to-end: a config
// referencing a container name absent from the target template produces an
// error and performs zero writes.
func TestPollAPIServer_UnknownContainerRejected(t *testing.T) {
	const typoConfig = `{"typo":{"requests":{"cpu":{"base":"20m"}}}}`
	cluster := fakeCluster{
		cores:     []int{2},
		target:    deployment("web", ctr("main", "10m")),
		pods:      []apiv1.Pod{ownedPod("web-abc12-a", "web-abc12", ctr("main", "10m"))},
		hasResize: true,
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlace, config: typoConfig})
	if err == nil || !strings.Contains(err.Error(), "typo") {
		t.Fatalf("err = %v, want error naming unknown container \"typo\"", err)
	}
	if rec.resizePatchCount() != 0 || rec.templatePatched() {
		t.Errorf("writes = resize:%d templatePatched:%v, want 0/false", rec.resizePatchCount(), rec.templatePatched())
	}
}

// TestPollAPIServer_OwnedReplicaSetRejected verifies 1.11 end-to-end: targeting
// a Deployment-owned ReplicaSet directly fails before any template or pod write.
func TestPollAPIServer_OwnedReplicaSetRejected(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"20m"}}}}`
	rs := replicaset("web-abc12", ctr("main", "10m"))
	rs.OwnerReferences = []metav1.OwnerReference{controllerRef("Deployment", "web")}
	cluster := fakeCluster{
		cores:     []int{2},
		target:    rs,
		pods:      []apiv1.Pod{ownedPod("web-abc12-a", "web-abc12", ctr("main", "10m"))},
		hasResize: true,
	}
	rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlace, config: baseConfig})
	if err == nil || !strings.Contains(err.Error(), "Deployment/web") {
		t.Fatalf("err = %v, want error naming Deployment/web", err)
	}
	if rec.resizePatchCount() != 0 || rec.templatePatched() {
		t.Errorf("writes = resize:%d templatePatched:%v, want 0/false", rec.resizePatchCount(), rec.templatePatched())
	}
}

// TestPollAPIServer_DegradedInPlaceOrRecreateRejectsOwnedReplicaSet verifies
// Finding 8: when InPlaceOrRecreate degrades to Recreate (missing pods/resize
// or server < 1.33), targeting a controller-owned ReplicaSet is still rejected
// with zero writes, while a standalone ReplicaSet still succeeds.
func TestPollAPIServer_DegradedInPlaceOrRecreateRejectsOwnedReplicaSet(t *testing.T) {
	const baseConfig = `{"main":{"requests":{"cpu":{"base":"20m"}}}}`
	for _, tc := range []struct {
		name          string
		hasResize     bool
		serverVersion string
		owned         bool
		wantErr       bool
	}{
		{"owned RS, missing subresource", false, "v1.34.0", true, true},
		{"owned RS, server 1.32", true, "v1.32.4", true, true},
		{"standalone RS, degraded mode succeeds", false, "v1.34.0", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rs := replicaset("web-abc12", ctr("main", "10m"))
			if tc.owned {
				rs.OwnerReferences = []metav1.OwnerReference{controllerRef("Deployment", "web")}
			}
			cluster := fakeCluster{
				cores:         []int{2},
				target:        rs,
				pods:          []apiv1.Pod{ownedPod("web-abc12-a", "web-abc12", ctr("main", "10m"))},
				hasResize:     tc.hasResize,
				serverVersion: tc.serverVersion,
			}
			rec, err := runPoll(t, scenario{cluster: cluster, mode: k8sclient.ResizeModeInPlaceOrRecreate, config: baseConfig})
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "Deployment/web") {
					t.Fatalf("err = %v, want error naming Deployment/web", err)
				}
				if rec.templatePatched() || rec.resizePatchCount() != 0 {
					t.Errorf("writes = resize:%d templatePatched:%v, want 0/false", rec.resizePatchCount(), rec.templatePatched())
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !rec.templatePatched() {
					t.Errorf("expected template patch for standalone RS in degraded mode")
				}
			}
		})
	}
}

// TestPollAPIServer_OnDeleteDaemonSetTemplateSidecarBlocksEviction verifies
// Finding 2 end-to-end through k8sClient.UpdateResources: when an OnDelete
// DaemonSet's template has a new 3-CPU sidecar absent from the live pod, the
// fit check accounts for the template (2+3 = 5 CPU > 4 CPU node) and refuses
// to evict the running agent.
func TestPollAPIServer_OnDeleteDaemonSetTemplateSidecarBlocksEviction(t *testing.T) {
	// base 2 CPU -> desired 2 CPU for agent.
	const cfg = `{"agent":{"requests":{"cpu":{"base":"2"}}}}`
	ds := daemonset("agent-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("agent", "2"), ctr("sidecar", "3"))
	livePod := directlyOwnedPod(t, "agent-ds-node1", ds, ctr("agent", "100m"))
	livePod.Spec.NodeName = "node-1"
	livePod.Status.ContainerStatuses = []apiv1.ContainerStatus{{
		Name:      "agent",
		State:     apiv1.ContainerState{Running: &apiv1.ContainerStateRunning{}},
		Resources: nil, // unsupported node -> rejected -> fallback
	}}

	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/nodes/node-1":
			b, _ := json.Marshal(&apiv1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     apiv1.NodeStatus{Allocatable: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("4"), apiv1.ResourceMemory: resource.MustParse("8Gi")}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/pods":
			b, _ := json.Marshal(&apiv1.PodList{Items: []apiv1.Pod{livePod}})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		}
		fc := fakeCluster{cores: []int{4}, target: ds, pods: []apiv1.Pod{livePod}, hasResize: true}
		fc.handler(t, rec)(w, req)
	}))
	defer server.Close()

	resizerClock := clocktesting.NewFakeClock(time.Now())
	kubeconfig := writeTempKubeconfig(t, server.URL)
	fallback := k8sclient.ResizeFallbackConfig{
		GracePeriod:      5 * time.Minute,
		MaxPodsPerCycle:  1,
		DisruptionMethod: k8sclient.FallbackDisruptionEviction,
	}
	client, err := k8sclient.NewK8sClient(testNamespace, "daemonset/agent-ds", kubeconfig, false, k8sclient.ResizeModeInPlaceOrRecreate, fallback, "", resizerClock)
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	var scaleCfg ScaleConfig
	if err := json.Unmarshal([]byte(cfg), &scaleCfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	as := &AutoScaler{
		k8sClient:     client,
		defaultConfig: scaleCfg,
		pollPeriod:    5 * time.Second,
		clock:         clocktesting.NewFakeClock(time.Now()),
		stopCh:        make(chan struct{}),
	}
	if err := as.pollAPIServer(context.Background()); err != nil {
		t.Fatalf("cycle 1: %v", err)
	}
	resizerClock.Step(6 * time.Minute)
	if err := as.pollAPIServer(context.Background()); err != nil {
		t.Fatalf("cycle 2: %v", err)
	}
	if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
		t.Errorf("evictions=%d deletes=%d, want 0/0 (template requires 5 CPU on 4 CPU node)", rec.evictionCount(), rec.deleteCount())
	}
}

// TestPollAPIServer_OnDeleteDaemonSetAdmissionAddedSidecarBlocksEviction
// verifies Finding 1.3 end-to-end: when a mutating admission webhook adds a
// 3-CPU sidecar to the DaemonSet template during PatchTemplate, the cached
// TemplatePodSpec reflects that sidecar immediately so the same-cycle fit
// check blocks eviction on a 4-CPU node.
func TestPollAPIServer_OnDeleteDaemonSetAdmissionAddedSidecarBlocksEviction(t *testing.T) {
	const cfg = `{"agent":{"requests":{"cpu":{"base":"2"}}}}`
	ds := daemonset("agent-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("agent", "100m"))
	livePod := directlyOwnedPod(t, "agent-ds-node1", ds, ctr("agent", "100m"))
	livePod.Spec.NodeName = "node-1"
	livePod.Status.ContainerStatuses = []apiv1.ContainerStatus{{
		Name:      "agent",
		State:     apiv1.ContainerState{Running: &apiv1.ContainerStateRunning{}},
		Resources: nil, // unsupported node -> rejected -> fallback
	}}

	rec := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/"+testNamespace+"/daemonsets/agent-ds":
			body, _ := io.ReadAll(req.Body)
			rec.recordTemplatePatch(req.URL.Path, body)
			applyTemplatePatch(ds, body)
			// Simulate admission webhook injecting a 3-CPU sidecar on template PATCH.
			ds.Spec.Template.Spec.Containers = append(ds.Spec.Template.Spec.Containers, ctr("injected-sidecar", "3"))
			b, _ := json.Marshal(ds)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/nodes/node-1":
			b, _ := json.Marshal(&apiv1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     apiv1.NodeStatus{Allocatable: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("4"), apiv1.ResourceMemory: resource.MustParse("8Gi")}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/pods":
			b, _ := json.Marshal(&apiv1.PodList{Items: []apiv1.Pod{livePod}})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		}
		fc := fakeCluster{cores: []int{4}, target: ds, pods: []apiv1.Pod{livePod}, hasResize: true}
		fc.handler(t, rec)(w, req)
	}))
	defer server.Close()

	resizerClock := clocktesting.NewFakeClock(time.Now())
	kubeconfig := writeTempKubeconfig(t, server.URL)
	fallback := k8sclient.ResizeFallbackConfig{
		GracePeriod:      5 * time.Minute,
		MaxPodsPerCycle:  1,
		DisruptionMethod: k8sclient.FallbackDisruptionEviction,
	}
	client, err := k8sclient.NewK8sClient(testNamespace, "daemonset/agent-ds", kubeconfig, false, k8sclient.ResizeModeInPlaceOrRecreate, fallback, "", resizerClock)
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	var scaleCfg ScaleConfig
	if err := json.Unmarshal([]byte(cfg), &scaleCfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	as := &AutoScaler{
		k8sClient:     client,
		defaultConfig: scaleCfg,
		pollPeriod:    5 * time.Second,
		clock:         clocktesting.NewFakeClock(time.Now()),
		stopCh:        make(chan struct{}),
	}
	if err := as.pollAPIServer(context.Background()); err != nil {
		t.Fatalf("cycle 1: %v", err)
	}
	resizerClock.Step(6 * time.Minute)
	if err := as.pollAPIServer(context.Background()); err != nil {
		t.Fatalf("cycle 2: %v", err)
	}
	if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
		t.Errorf("evictions=%d deletes=%d, want 0/0 (admission-added 3-CPU sidecar makes replacement 5 CPU > 4 CPU node)", rec.evictionCount(), rec.deleteCount())
	}
}

// TestPollAPIServer_OnDeleteDaemonSetFailedTemplateSyncSuppressesFallback
// verifies that when initial template synchronization fails (e.g. HTTP 500),
// UpdateResources does not retry the template PATCH inside fallback (which
// could admit a new sidecar after a pre-retry fit check already passed) and
// suppresses fallback eviction until the next poll synchronizes the template
// and evaluates fit against the persisted spec.
func TestPollAPIServer_OnDeleteDaemonSetFailedTemplateSyncSuppressesFallback(t *testing.T) {
	const cfg = `{"agent":{"requests":{"cpu":{"base":"2"}}}}`
	ds := daemonset("agent-ds", appsv1.OnDeleteDaemonSetStrategyType, ctr("agent", "100m"))
	livePod := directlyOwnedPod(t, "agent-ds-node1", ds, ctr("agent", "100m"))
	livePod.Spec.NodeName = "node-1"
	livePod.Status.ContainerStatuses = []apiv1.ContainerStatus{{
		Name:      "agent",
		State:     apiv1.ContainerState{Running: &apiv1.ContainerStateRunning{}},
		Resources: nil, // unsupported node -> rejected -> fallback
	}}

	rec := &requestRecorder{}
	var templateAttempts int
	failNextTemplatePatch := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/"+testNamespace+"/daemonsets/agent-ds":
			templateAttempts++
			body, _ := io.ReadAll(req.Body)
			rec.recordTemplatePatch(req.URL.Path, body)
			if failNextTemplatePatch {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			applyTemplatePatch(ds, body)
			// Admission adds a 3-CPU sidecar when the patch eventually succeeds.
			ds.Spec.Template.Spec.Containers = append(ds.Spec.Template.Spec.Containers, ctr("injected-sidecar", "3"))
			b, _ := json.Marshal(ds)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/nodes/node-1":
			b, _ := json.Marshal(&apiv1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     apiv1.NodeStatus{Allocatable: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("4"), apiv1.ResourceMemory: resource.MustParse("8Gi")}},
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		case req.Method == http.MethodGet && req.URL.Path == "/api/v1/pods":
			b, _ := json.Marshal(&apiv1.PodList{Items: []apiv1.Pod{livePod}})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		}
		fc := fakeCluster{cores: []int{4}, target: ds, pods: []apiv1.Pod{livePod}, hasResize: true}
		fc.handler(t, rec)(w, req)
	}))
	defer server.Close()

	resizerClock := clocktesting.NewFakeClock(time.Now())
	kubeconfig := writeTempKubeconfig(t, server.URL)
	fallback := k8sclient.ResizeFallbackConfig{
		GracePeriod:      5 * time.Minute,
		MaxPodsPerCycle:  1,
		DisruptionMethod: k8sclient.FallbackDisruptionEviction,
	}
	client, err := k8sclient.NewK8sClient(testNamespace, "daemonset/agent-ds", kubeconfig, false, k8sclient.ResizeModeInPlaceOrRecreate, fallback, "", resizerClock)
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	var scaleCfg ScaleConfig
	if err := json.Unmarshal([]byte(cfg), &scaleCfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	as := &AutoScaler{
		k8sClient:     client,
		defaultConfig: scaleCfg,
		pollPeriod:    5 * time.Second,
		clock:         clocktesting.NewFakeClock(time.Now()),
		stopCh:        make(chan struct{}),
	}

	// Cycle 1: template patch fails; pod rejection clock starts.
	if err := as.pollAPIServer(context.Background()); err == nil {
		t.Fatalf("cycle 1: expected template patch error, got nil")
	}
	if templateAttempts != 1 {
		t.Fatalf("cycle 1: templateAttempts = %d, want 1", templateAttempts)
	}

	// Cycle 2 (past grace): initial template patch fails with 500; fallback
	// must NOT retry the template PATCH or evict in the same cycle.
	resizerClock.Step(6 * time.Minute)
	if err := as.pollAPIServer(context.Background()); err == nil {
		t.Fatalf("cycle 2: expected template patch error, got nil")
	}
	if templateAttempts != 2 {
		t.Errorf("cycle 2: templateAttempts = %d, want 2 (must not retry failed template PATCH inside fallback)", templateAttempts)
	}
	if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
		t.Errorf("cycle 2: evictions=%d deletes=%d, want 0/0", rec.evictionCount(), rec.deleteCount())
	}

	// Cycle 3: template patch succeeds and admission injects 3-CPU sidecar;
	// fresh fit check sees 5 CPU > 4 CPU node and still blocks eviction.
	failNextTemplatePatch = false
	if err := as.pollAPIServer(context.Background()); err != nil {
		t.Fatalf("cycle 3: unexpected error: %v", err)
	}
	if rec.evictionCount() != 0 || rec.deleteCount() != 0 {
		t.Errorf("cycle 3: evictions=%d deletes=%d, want 0/0 (5 CPU replacement does not fit 4 CPU node)", rec.evictionCount(), rec.deleteCount())
	}
}
