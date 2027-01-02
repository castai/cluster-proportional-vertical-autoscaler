/*
Copyright 2016 The Kubernetes Authors All rights reserved.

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
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/kubernetes-sigs/cluster-proportional-vertical-autoscaler/pkg/version"

	"github.com/golang/glog"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/clock"
)

// K8sClient - Wraps all needed client functionalities for autoscaler
type K8sClient interface {
	// GetClusterSize counts schedulable nodes and cores in the cluster
	GetClusterSize(ctx context.Context) (*ClusterSize, error)
	// UpdateResources updates the resource needs for the containers in the target.
	// reqsChanged indicates the desired resources differ from what cpvpa last
	// applied; it gates the (disruptive) template patch. When resize mode is
	// InPlace or InPlaceOrRecreate, running pods are converged via the /resize
	// subresource and the template is left untouched on the happy path.
	UpdateResources(ctx context.Context, resources map[string]v1.ResourceRequirements, reqsChanged bool) error
}

// k8sClient - Wraps all Kubernetes API client functionality.
type k8sClient struct {
	target        *targetMeta
	clientset     kubernetes.Interface
	dryRun        bool
	requestedMode ResizeMode
	resizeMode    ResizeMode
	podResizer    *podResizer
	// lastProblems is the problem part of the last cycle summary, so the
	// summary is raised to Warning only when it changes.
	lastProblems cycleProblems
}

// NewK8sClient gives a k8sClient with the given dependencies.
func NewK8sClient(namespace, target, kubeconfig string, dryRun bool, mode ResizeMode, fallbackCfg ResizeFallbackConfig, onConflict ConflictPolicy, clk clock.PassiveClock) (K8sClient, error) {
	var config *rest.Config
	var err error
	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		config, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	config.UserAgent = userAgent()
	// Use protobufs for communication with apiserver.
	config.ContentType = "application/vnd.kubernetes.protobuf"
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}

	tgt, err := makeTarget(clientset, target, namespace)
	if err != nil {
		return nil, err
	}

	requestedMode := mode
	mode, err = resolveResizeMode(clientset, mode, resizeDiscoveryBackoff)
	if err != nil {
		return nil, err
	}

	var resizer *podResizer
	if mode != ResizeModeRecreate {
		resizer = &podResizer{
			resizeMode:     mode,
			fallbackConfig: fallbackCfg,
			dryRun:         dryRun,
			clock:          clk,
			clientset:      clientset,
			tracker:        newResizeTracker(),
			onConflict:     onConflict,
		}
	}

	kc, err := newK8sClient(clientset, tgt, resizer, mode, dryRun)
	if err != nil {
		return nil, err
	}
	kc.requestedMode = requestedMode
	return kc, nil
}

// newK8sClient builds a k8sClient from its core dependencies.
func newK8sClient(
	clientset kubernetes.Interface,
	target *targetMeta,
	podResizer *podResizer,
	mode ResizeMode,
	dryRun bool,
) (*k8sClient, error) {
	return &k8sClient{
		clientset:     clientset,
		target:        target,
		dryRun:        dryRun,
		podResizer:    podResizer,
		requestedMode: mode,
		resizeMode:    mode,
	}, nil
}

func userAgent() string {
	command := ""
	if len(os.Args) > 0 && len(os.Args[0]) > 0 {
		command = filepath.Base(os.Args[0])
	}
	if len(command) == 0 {
		command = "cpvpa"
	}
	return command + "/" + version.Version
}

func makeTarget(client kubernetes.Interface, target, namespace string) (*targetMeta, error) {
	splits := strings.Split(target, "/")
	if len(splits) != 2 {
		return nil, fmt.Errorf("target format error: %v", target)
	}
	kind := splits[0]
	name := splits[1]

	kind, groupVersions, err := discoverAPI(client, kind)
	if err != nil {
		return nil, err
	}

	tgt, err := newTargetMeta(kind, groupVersions, namespace, name)
	if err != nil {
		return nil, err
	}

	glog.V(4).Infof("Discovered target %s in %v", target, tgt.GroupVersion)
	return tgt, nil
}

func discoverAPI(client kubernetes.Interface, kindArg string) (kind string, groupVersions map[string]bool, err error) {
	var plural string
	switch strings.ToLower(kindArg) {
	case "deployment":
		kind = "Deployment"
		plural = "deployments"
	case "daemonset":
		kind = "DaemonSet"
		plural = "daemonsets"
	case "replicaset":
		kind = "ReplicaSet"
		plural = "replicasets"
	case "statefulset":
		kind = "StatefulSet"
		plural = "statefulsets"
	default:
		return "", nil, fmt.Errorf("unknown kind %q", kindArg)
	}

	resourceLists, err := client.Discovery().ServerPreferredNamespacedResources()
	if err != nil {
		if !discovery.IsGroupDiscoveryFailedError(err) {
			return "", nil, fmt.Errorf("failed to discover preferred resources: %v", err)
		}
		glog.Warningf("Failed to discover some groups: %v", err)
	}

	groupVersions = map[string]bool{}
	for _, resourceList := range resourceLists {
		for _, res := range resourceList.APIResources {
			if res.Name == plural && res.Kind == kind {
				groupVersions[resourceList.GroupVersion] = true
			}
		}
	}

	if len(groupVersions) == 0 {
		return "", nil, fmt.Errorf("failed to discover apigroup for kind %q", kind)
	}

	return kind, groupVersions, nil
}

// targetMeta stores the scalable target resource.
type targetMeta struct {
	Kind         string
	GroupVersion string
	Namespace    string
	Name         string
	patcher      patchFunc
}

// Captures the namespace and name to patch, calls the best resource-specific
// patch method, and returns the patched pod template's container resources and
// new resourceVersion when the server returns the updated object.
type patchFunc func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error)

func newTargetMeta(kind string, groupVersions map[string]bool, namespace, name string) (*targetMeta, error) {
	groupVer, patcher, err := findPatcher(kind, groupVersions)
	if err != nil {
		return nil, err
	}

	return &targetMeta{
		Kind:         kind,
		GroupVersion: groupVer,
		Namespace:    namespace,
		Name:         name,
		patcher:      patcher,
	}, nil
}

func (tgt *targetMeta) Patch(ctx context.Context, client kubernetes.Interface, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
	return tgt.patcher(ctx, client, tgt.Namespace, tgt.Name, pt, data)
}

// findPatcher returns a groupVersion string and a patch function for the
// specified kind.  This is needed because, at least in theory, the schema of a
// resource could change dramatically, and we should use statically versioned
// types everywhere.  In practice, it's unlikely that the bits we care about
// would change (since we PATCH).  Alas, there's not a great way to dynamically
// use whatever is "latest".  The fallout of this is that we will need to update
// this program when new API group-versions are introduced.
func findPatcher(kind string, groupVersions map[string]bool) (string, patchFunc, error) {
	switch strings.ToLower(kind) {
	case "deployment":
		return findDeploymentPatcher(groupVersions)
	case "daemonset":
		return findDaemonSetPatcher(groupVersions)
	case "replicaset":
		return findReplicaSetPatcher(groupVersions)
	case "statefulset":
		return findStatefulSetPatcher(groupVersions)
	}
	// This should not happen, we already validated it.
	return "", nil, fmt.Errorf("unknown target kind: %s", kind)
}

func findDeploymentPatcher(groupVersions map[string]bool) (string, patchFunc, error) {
	// Find the best API to use - newest API first.
	if groupVersions["apps/v1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1().Deployments(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta2"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta2().Deployments(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta2", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta1().Deployments(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta1", patchFunc(fn), nil
	}
	if groupVersions["extensions/v1beta1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.ExtensionsV1beta1().Deployments(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "extensions/v1beta1", patchFunc(fn), nil
	}
	return "", nil, fmt.Errorf("no supported API group for target: %v", groupVersions)
}

func findDaemonSetPatcher(groupVersions map[string]bool) (string, patchFunc, error) {
	// Find the best API to use - newest API first.
	if groupVersions["apps/v1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1().DaemonSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta2"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta2().DaemonSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta2", patchFunc(fn), nil
	}
	if groupVersions["extensions/v1beta1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.ExtensionsV1beta1().DaemonSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "extensions/v1beta1", patchFunc(fn), nil
	}
	return "", nil, fmt.Errorf("no supported API group for target: %v", groupVersions)
}

func findReplicaSetPatcher(groupVersions map[string]bool) (string, patchFunc, error) {
	// Find the best API to use - newest API first.
	if groupVersions["apps/v1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1().ReplicaSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta2"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta2().ReplicaSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta2", patchFunc(fn), nil
	}
	if groupVersions["extensions/v1beta1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.ExtensionsV1beta1().ReplicaSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "extensions/v1beta1", patchFunc(fn), nil
	}
	return "", nil, fmt.Errorf("no supported API group for target: %v", groupVersions)
}

func findStatefulSetPatcher(groupVersions map[string]bool) (string, patchFunc, error) {
	// Find the best API to use - newest API first.
	if groupVersions["apps/v1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1().StatefulSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta2"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta2().StatefulSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta2", patchFunc(fn), nil
	}
	if groupVersions["apps/v1beta1"] {
		fn := func(ctx context.Context, client kubernetes.Interface, namespace, name string, pt types.PatchType, data []byte) (map[string]v1.ResourceRequirements, string, error) {
			obj, err := client.AppsV1beta1().StatefulSets(namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{FieldManager: FieldManager})
			if err != nil || obj == nil {
				return nil, "", err
			}
			return containerResources(obj.Spec.Template.Spec.Containers), obj.ResourceVersion, nil
		}
		return "apps/v1beta1", patchFunc(fn), nil
	}
	return "", nil, fmt.Errorf("no supported API group for target: %v", groupVersions)
}

type targetSpec struct {
	UID             types.UID
	ResourceVersion string
	PodSelector     labels.Selector
	IsSelfHealing   bool
	// TemplatePatchSafe: patching the template never rolls pods, now or
	// later (bare ReplicaSets, OnDelete DaemonSets/StatefulSets). Not true
	// for a paused Deployment (it rolls on resume) or a partitioned
	// StatefulSet (it rolls the ordinals at or above the partition).
	TemplatePatchSafe bool
	// RecreatesAtNewSize: a pod deleted by the fallback is recreated from
	// the current template. False for a paused Deployment (its old
	// ReplicaSet recreates it) and a partitioned StatefulSet (ordinals below
	// the partition come back at the current revision).
	RecreatesAtNewSize bool
	// TemplateResources is the current per-container resources in the
	// workload's pod template, captured when the spec is fetched. It lets
	// PatchTemplate detect when a template patch would be a no-op.
	TemplateResources map[string]v1.ResourceRequirements
	// TemplatePodSpec is the current workload pod template spec, used by
	// DaemonSet fit checks so replacements reflect template changes (new
	// sidecars, init containers, unmanaged container updates, pod-level
	// resources) rather than only the old live pod's spec.
	TemplatePodSpec *v1.PodSpec
	// Replicas is the desired replica count for Deployment/ReplicaSet/StatefulSet
	// (0 when unknown or for DaemonSets).
	Replicas int32
	// RolloutInProgress is true when a Deployment is actively rolling out a
	// template change (unobserved generation or mixed/surged ReplicaSets).
	RolloutInProgress bool
	// OrderedReady is true for an OnDelete StatefulSet with OrderedReady pod
	// management (the default), where an unready lower ordinal blocks creation
	// of subsequent ordinals.
	OrderedReady bool
}

// rsInfo caches the fetched ReplicaSet identity, ownership, and template
// resources per name for one resize cycle.
type rsInfo struct {
	uid       types.UID
	owned     bool
	resources map[string]v1.ResourceRequirements
}

// targetClient encapsulates the target workload object and its client
// dependencies for querying and patching.
type targetClient struct {
	meta      targetMeta
	clientset kubernetes.Interface
	dryRun    bool

	cachedSpec *targetSpec
	// rsCache caches, per ReplicaSet name, its UID, Deployment ownership, and
	// template resources. A targetClient lives for one cycle.
	rsCache map[string]rsInfo
}

// PatchTemplate updates spec.template.spec.containers[].resources on the workload.
// It returns whether the patch actually changed the template: if the template
// is already known to match desired for every managed container, no patch is
// issued and changed is false.
//
// This method deliberately does NOT fetch the spec here as it resolves the target
// via apps/v1, which is correct for the in-place modes (they require Kubernetes
// 1.33+, where these kinds exist only in apps/v1) but not necessarily for
// Recreate mode, which must keep working on older clusters whose target lives
// in an older API group.
func (t *targetClient) PatchTemplate(ctx context.Context, resources map[string]v1.ResourceRequirements) (changed bool, err error) {
	if t.cachedSpec != nil {
		if templateMatches(t.cachedSpec.TemplateResources, resources) {
			return false, nil // already at desired; patching would be a no-op
		}
		if reason := RequestAboveLimit(t.cachedSpec.TemplateResources, resources); reason != "" {
			// Replicate the API server's request<=limit validation locally:
			// a template that would ship requests above limits is Invalid and
			// would 422 every poll. Only possible when the template has
			// been fetched (in-place fallback path); Recreate mode has no
			// cached spec and keeps the legacy behavior.
			return false, fmt.Errorf("invalid resources: %s", reason)
		}
	}
	if t.dryRun {
		glog.Infof("dry-run: would patch %s/%s template resources", t.meta.Kind, t.meta.Name)
		return true, nil
	}
	ctrs := make([]interface{}, 0, len(resources))
	for ctrName, res := range resources {
		ctrs = append(ctrs, map[string]interface{}{
			"name":      ctrName,
			"resources": res,
		})
	}
	meta := map[string]interface{}{
		"name": t.meta.Name,
	}
	if t.cachedSpec != nil {
		if t.cachedSpec.UID != "" {
			meta["uid"] = t.cachedSpec.UID
		}
		if t.cachedSpec.ResourceVersion != "" {
			meta["resourceVersion"] = t.cachedSpec.ResourceVersion
		}
	}
	patch := map[string]interface{}{
		"apiVersion": t.meta.GroupVersion,
		"kind":       t.meta.Kind,
		"metadata":   meta,
		"spec": map[string]interface{}{
			"template": map[string]interface{}{
				"spec": map[string]interface{}{
					"containers": ctrs,
				},
			},
		},
	}

	jb, err := json.Marshal(patch)
	if err != nil {
		return false, fmt.Errorf("can't marshal template patch to JSON: %v", err)
	}
	returned, newRV, err := t.meta.Patch(ctx, t.clientset, types.StrategicMergePatchType, jb)
	if err != nil {
		return false, fmt.Errorf("template patch failed: %v", err)
	}
	// Keep the cached template in step with what the API server persisted, so
	// admission mutations are surfaced instead of masked, and a second
	// PatchTemplate in the same cycle is recognized as a no-op.
	if t.cachedSpec != nil {
		if newRV != "" {
			t.cachedSpec.ResourceVersion = newRV
		}
		if len(returned) > 0 {
			t.cachedSpec.TemplateResources = returned
			if !templateMatches(returned, resources) {
				return false, fmt.Errorf("template patch was mutated on admission (desired %s, got %s)",
					formatResourceRequests(resources), formatResourceRequests(returned))
			}
		} else {
			merged := make(map[string]v1.ResourceRequirements, len(t.cachedSpec.TemplateResources))
			for name, r := range t.cachedSpec.TemplateResources {
				merged[name] = r
			}
			for name, want := range resources {
				have := merged[name]
				merged[name] = v1.ResourceRequirements{
					Requests: mergeResourceList(have.Requests, want.Requests),
					Limits:   mergeResourceList(have.Limits, want.Limits),
					Claims:   have.Claims,
				}
			}
			t.cachedSpec.TemplateResources = merged
		}
	}
	return true, nil
}

// containerResources extracts a name->resources map from a container list.
func containerResources(containers []v1.Container) map[string]v1.ResourceRequirements {
	out := make(map[string]v1.ResourceRequirements, len(containers))
	for i := range containers {
		out[containers[i].Name] = containers[i].Resources
	}
	return out
}

// templateMatches reports whether have already satisfies desired for every
// managed container (a missing container counts as a mismatch).
func templateMatches(have, desired map[string]v1.ResourceRequirements) bool {
	for name, want := range desired {
		got, ok := have[name]
		if !ok || !resourcesSatisfied(got, want) {
			return false
		}
	}
	return true
}

// GetOwnedPods returns the live pods owned by this target.  It fetches the
// selector, lists pods in the target namespace, and filters out pods not
// owned by the target.
func (t *targetClient) GetOwnedPods(ctx context.Context) ([]v1.Pod, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return nil, err
	}

	list, err := t.clientset.CoreV1().Pods(t.meta.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: spec.PodSelector.String(),
	})
	if err != nil {
		return nil, err
	}

	var owned []v1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		owns, err := t.ownsPod(ctx, *spec, pod)
		if err != nil {
			return nil, err
		}
		if !owns {
			continue
		}
		owned = append(owned, *pod)
	}
	return owned, nil
}

// ownsPod reports whether pod is controlled by this target.
//
// For ReplicaSet, DaemonSet and StatefulSet targets the pod's controller is
// the target itself, so it compares UIDs directly.
//
// For Deployment targets the pod is controlled by a ReplicaSet, which must
// in turn be controlled by the Deployment. The name convention
// "<deployment>-<pod-template-hash>" is only a cheap first filter: a
// standalone ReplicaSet or another controller's (e.g. an Argo Rollout with
// the same name) can match it, so the ReplicaSet's controller UID is checked
// too, one GET per ReplicaSet per cycle.
func (t *targetClient) ownsPod(ctx context.Context, spec targetSpec, pod *v1.Pod) (bool, error) {
	ctrl := metav1.GetControllerOf(pod)
	if ctrl == nil {
		return false, nil // orphan or no controlling owner
	}
	ctrlKind := strings.ToLower(ctrl.Kind)
	switch strings.ToLower(t.meta.Kind) {
	case "replicaset":
		return ctrlKind == "replicaset" && spec.UID != "" && ctrl.UID == spec.UID, nil
	case "daemonset":
		return ctrlKind == "daemonset" && spec.UID != "" && ctrl.UID == spec.UID, nil
	case "statefulset":
		return ctrlKind == "statefulset" && spec.UID != "" && ctrl.UID == spec.UID, nil
	case "deployment":
		if ctrlKind != "replicaset" || spec.UID == "" || ctrl.UID == "" {
			return false, nil
		}
		prefix := t.meta.Name + "-"
		if !strings.HasPrefix(ctrl.Name, prefix) {
			return false, nil
		}
		if hash := ctrl.Name[len(prefix):]; hash == "" || strings.Contains(hash, "-") {
			return false, nil
		}
		info, ok := t.rsCache[ctrl.Name]
		if !ok {
			rs, err := t.clientset.AppsV1().ReplicaSets(t.meta.Namespace).Get(ctx, ctrl.Name, metav1.GetOptions{})
			switch {
			case apierrors.IsNotFound(err):
				// Deleted since the pod was listed: the pod is going away too.
			case err != nil:
				return false, fmt.Errorf("get ReplicaSet %s/%s: %w", t.meta.Namespace, ctrl.Name, err)
			default:
				rsCtrl := metav1.GetControllerOf(rs)
				info = rsInfo{
					uid:       rs.UID,
					owned:     rsCtrl != nil && strings.EqualFold(rsCtrl.Kind, "deployment") && rsCtrl.UID == spec.UID,
					resources: containerResources(rs.Spec.Template.Spec.Containers),
				}
			}
			if t.rsCache == nil {
				t.rsCache = make(map[string]rsInfo)
			}
			t.rsCache[ctrl.Name] = info
		}
		return info.owned && info.uid == ctrl.UID, nil
	default:
		return false, nil
	}
}

func (t *targetClient) trySyncSpec(ctx context.Context) (*targetSpec, error) {
	if t.cachedSpec != nil {
		return t.cachedSpec, nil
	}
	spec, err := t.fetchSpec(ctx)
	if err != nil {
		return nil, err
	}

	t.cachedSpec = spec
	return spec, nil
}

func (t *targetClient) fetchSpec(ctx context.Context) (*targetSpec, error) {
	var spec targetSpec
	var selector *metav1.LabelSelector

	switch strings.ToLower(t.meta.Kind) {
	case "deployment":
		dep, err := t.clientset.AppsV1().Deployments(t.meta.Namespace).Get(ctx, t.meta.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		selector = dep.Spec.Selector
		spec.UID = dep.UID
		spec.ResourceVersion = dep.ResourceVersion
		// A paused Deployment neither rolls on a template patch nor
		// recreates pods from the new template (its old ReplicaSet does).
		spec.IsSelfHealing = !dep.Spec.Paused
		spec.RecreatesAtNewSize = !dep.Spec.Paused
		spec.TemplateResources = containerResources(dep.Spec.Template.Spec.Containers)
		spec.TemplatePodSpec = dep.Spec.Template.Spec.DeepCopy()
		replicas := int32(1)
		if dep.Spec.Replicas != nil {
			replicas = *dep.Spec.Replicas
		}
		spec.Replicas = replicas
		spec.RolloutInProgress = dep.Status.ObservedGeneration < dep.Generation ||
			(dep.Status.Replicas > 0 && dep.Status.UpdatedReplicas < dep.Status.Replicas) ||
			(replicas > 0 && dep.Status.Replicas > replicas)
	case "daemonset":
		ds, err := t.clientset.AppsV1().DaemonSets(t.meta.Namespace).Get(ctx, t.meta.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		selector = ds.Spec.Selector
		spec.UID = ds.UID
		spec.ResourceVersion = ds.ResourceVersion
		onDelete := ds.Spec.UpdateStrategy.Type == appsv1.OnDeleteDaemonSetStrategyType
		spec.IsSelfHealing = !onDelete
		spec.TemplatePatchSafe = onDelete
		spec.RecreatesAtNewSize = true
		spec.TemplateResources = containerResources(ds.Spec.Template.Spec.Containers)
		spec.TemplatePodSpec = ds.Spec.Template.Spec.DeepCopy()
	case "replicaset":
		rs, err := t.clientset.AppsV1().ReplicaSets(t.meta.Namespace).Get(ctx, t.meta.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if ctrl := metav1.GetControllerOf(rs); ctrl != nil {
			return nil, fmt.Errorf("target ReplicaSet %s/%s is controlled by %s/%s; target the owning workload instead",
				t.meta.Namespace, t.meta.Name, ctrl.Kind, ctrl.Name)
		}
		selector = rs.Spec.Selector
		spec.UID = rs.UID
		spec.ResourceVersion = rs.ResourceVersion
		spec.TemplatePatchSafe = true
		spec.RecreatesAtNewSize = true
		spec.TemplateResources = containerResources(rs.Spec.Template.Spec.Containers)
		spec.TemplatePodSpec = rs.Spec.Template.Spec.DeepCopy()
		if rs.Spec.Replicas != nil {
			spec.Replicas = *rs.Spec.Replicas
		}
	case "statefulset":
		ss, err := t.clientset.AppsV1().StatefulSets(t.meta.Namespace).Get(ctx, t.meta.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		selector = ss.Spec.Selector
		spec.UID = ss.UID
		spec.ResourceVersion = ss.ResourceVersion
		// A partitioned rollout only rolls ordinals at or above the
		// partition; pods below it are recreated at the current revision.
		onDelete := ss.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType
		ru := ss.Spec.UpdateStrategy.RollingUpdate
		partitioned := !onDelete && ru != nil && ru.Partition != nil && *ru.Partition > 0
		spec.IsSelfHealing = !onDelete && !partitioned
		spec.TemplatePatchSafe = onDelete
		spec.RecreatesAtNewSize = !partitioned
		spec.TemplateResources = containerResources(ss.Spec.Template.Spec.Containers)
		spec.TemplatePodSpec = ss.Spec.Template.Spec.DeepCopy()
		spec.OrderedReady = onDelete && ss.Spec.PodManagementPolicy != appsv1.ParallelPodManagement
		if ss.Spec.Replicas != nil {
			spec.Replicas = *ss.Spec.Replicas
		}
	default:
		return nil, fmt.Errorf("unknown target kind: %s", t.meta.Kind)
	}

	if selector, err := metav1.LabelSelectorAsSelector(selector); err != nil {
		return nil, err
	} else {
		spec.PodSelector = selector
	}

	return &spec, nil
}

// IsSelfHealing reports whether the target controller recreates its pods on
// its own in response to a template change.
func (t *targetClient) IsSelfHealing(ctx context.Context) (bool, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return false, err
	}
	return spec.IsSelfHealing, nil
}

// TemplatePatchSafe reports whether patching the template never rolls pods,
// now or later.
func (t *targetClient) TemplatePatchSafe(ctx context.Context) (bool, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return false, err
	}
	return spec.TemplatePatchSafe, nil
}

// RecreatesAtNewSize reports whether a pod deleted by the fallback comes back
// from the current template.
func (t *targetClient) RecreatesAtNewSize(ctx context.Context) (bool, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return false, err
	}
	return spec.RecreatesAtNewSize, nil
}

// NodeBound reports whether the target's pods are pinned to their node
// (DaemonSet): a recreated pod asks the same node for the same resources, so
// recreation cannot fix a pod that does not fit its node.
func (t *targetClient) NodeBound() bool {
	return strings.EqualFold(t.meta.Kind, "daemonset")
}

// DesiredReplicas returns the target's configured replica count (0 for
// DaemonSets or unset).
func (t *targetClient) DesiredReplicas(ctx context.Context) (int32, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return 0, err
	}
	return spec.Replicas, nil
}

// TemplatePodSpec returns the target workload's current pod template spec.
func (t *targetClient) TemplatePodSpec(ctx context.Context) (*v1.PodSpec, error) {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return nil, err
	}
	return spec.TemplatePodSpec, nil
}

// OrderedReady reports whether the target is an OnDelete StatefulSet with
// OrderedReady pod management.
func (t *targetClient) OrderedReady() bool {
	return t.cachedSpec != nil && t.cachedSpec.OrderedReady
}

// ValidateManagedContainers verifies that every container name configured in
// desired exists in the target workload's regular pod template containers.
func (t *targetClient) ValidateManagedContainers(ctx context.Context, desired map[string]v1.ResourceRequirements) error {
	spec, err := t.trySyncSpec(ctx)
	if err != nil {
		return err
	}
	if len(spec.TemplateResources) == 0 {
		return nil
	}
	var missing []string
	for name := range desired {
		if _, ok := spec.TemplateResources[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("config references container(s) not present in %s/%s template: %s",
			t.meta.Kind, t.meta.Name, strings.Join(missing, ", "))
	}
	return nil
}

// PodRecreatesAtDesired reports whether directly evicting a stuck Deployment
// pod will recreate it at desired without a template rollout: the Deployment
// template already matches desired, no rollout is currently in progress, and
// the pod's owning ReplicaSet already carries the desired template.
func (t *targetClient) PodRecreatesAtDesired(ctx context.Context, pod *v1.Pod, desired map[string]v1.ResourceRequirements) bool {
	if !strings.EqualFold(t.meta.Kind, "deployment") || t.cachedSpec == nil {
		return false
	}
	if t.cachedSpec.RolloutInProgress || !templateMatches(t.cachedSpec.TemplateResources, desired) {
		return false
	}
	ctrl := metav1.GetControllerOf(pod)
	if ctrl == nil {
		return false
	}
	info, ok := t.rsCache[ctrl.Name]
	if !ok || !info.owned || info.uid != ctrl.UID || len(info.resources) == 0 {
		return false
	}
	return templateMatches(info.resources, desired)
}

// cycleProblems is the part of a resize cycle summary that needs attention.
// Each underlying pod is already logged once when it first shows up; the
// summary repeats the totals.
type cycleProblems struct {
	Rejected, Unsupported, FallbackSkippedNodeBound, FallbackSkippedOldSize, ExternalConflict, Unschedulable, RecreateStuck, EvictionBlocked, Errors int
}

// logCycle logs the cycle summary at V(1), raised to Warning when the
// problem counts change to a non-zero value, and to Info once when they
// clear. A stable problem state is not repeated as a Warning every poll.
func (k *k8sClient) logCycle(result resizeResult) {
	p := cycleProblems{
		Rejected:                 result.Rejected,
		Unsupported:              result.Unsupported,
		FallbackSkippedNodeBound: result.FallbackSkippedNodeBound,
		FallbackSkippedOldSize:   result.FallbackSkippedOldSize,
		ExternalConflict:         result.ExternalConflict,
		Unschedulable:            result.Unschedulable,
		RecreateStuck:            result.RecreateStuck,
		EvictionBlocked:          result.EvictionBlocked,
		Errors:                   result.Errors,
	}
	switch {
	case p != k.lastProblems && p != (cycleProblems{}):
		logWarningf("resize cycle: %+v", result)
	case p != k.lastProblems:
		glog.Infof("resize cycle: problems cleared: %+v", result)
	default:
		glog.V(1).Infof("resize cycle: %+v", result)
	}
	k.lastProblems = p
}

// ClusterSize defines the cluster status.
type ClusterSize struct {
	Nodes int
	Cores int
}

func (k *k8sClient) GetClusterSize(ctx context.Context) (clusterStatus *ClusterSize, err error) {
	opt := metav1.ListOptions{Watch: false}

	nodes, err := k.clientset.CoreV1().Nodes().List(ctx, opt)
	if err != nil || nodes == nil {
		return nil, err
	}
	clusterStatus = &ClusterSize{}
	clusterStatus.Nodes = len(nodes.Items)
	var tc resource.Quantity
	// All nodes are considered, even those that are marked as unshedulable,
	// this includes the master.
	for _, node := range nodes.Items {
		tc.Add(node.Status.Capacity[v1.ResourceCPU])
	}

	tcInt64, tcOk := tc.AsInt64()
	if !tcOk {
		return nil, fmt.Errorf("unable to compute integer values of cores in the cluster")
	}
	clusterStatus.Cores = int(tcInt64)
	return clusterStatus, nil
}

func (k *k8sClient) UpdateResources(ctx context.Context, resources map[string]v1.ResourceRequirements, reqsChanged bool) error {
	target := &targetClient{
		meta:      *k.target,
		clientset: k.clientset,
		dryRun:    k.dryRun,
	}

	if k.resizeMode == ResizeModeRecreate {
		if k.requestedMode != ResizeModeRecreate {
			// InPlaceOrRecreate degraded to Recreate on an older cluster:
			// keep in-place target safety checks (reject controller-owned
			// ReplicaSets and unknown container names) before patching.
			if err := target.ValidateManagedContainers(ctx, resources); err != nil {
				return err
			}
		}
		if !reqsChanged {
			return nil
		}
		_, err := target.PatchTemplate(ctx, resources)
		return err
	}

	// Targets whose template patch never rolls pods (bare ReplicaSets,
	// OnDelete DaemonSets and StatefulSets) get the template patched before
	// pods are resized: every pod created afterwards starts at the right
	// size instead of waiting to be resized in place. The call is a no-op
	// once the template matches desired. All other targets keep the
	// original template (InPlace never triggers a rollout, including a
	// deferred one on resuming a paused Deployment); only the
	// InPlaceOrRecreate fallback may change it. A failed template patch
	// (RBAC, conflict, request above limit) must not block in-place
	// resizing of the live pods: it is reported after the resize pass.
	patchSafe, err := target.TemplatePatchSafe(ctx)
	if err != nil {
		return fmt.Errorf("template check: %w", err)
	}
	if err := target.ValidateManagedContainers(ctx, resources); err != nil {
		return err
	}
	var templateErr error
	if patchSafe {
		if _, err := target.PatchTemplate(ctx, resources); err != nil {
			templateErr = fmt.Errorf("template patch: %w", err)
		}
	}

	result, err := k.podResizer.resizeRunningPods(ctx, target, resources)
	k.logCycle(result)
	if err != nil {
		return errors.Join(templateErr, fmt.Errorf("in-place resize: %w", err))
	}
	return templateErr
}
