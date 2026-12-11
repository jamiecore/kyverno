package policy

import (
	"testing"

	"github.com/go-logr/logr"
	policiesv1beta1 "github.com/kyverno/api/api/policies.kyverno.io/v1beta1"
	"github.com/kyverno/kyverno/api/kyverno"
	kyvernov1 "github.com/kyverno/kyverno/api/kyverno/v1"
	"github.com/kyverno/kyverno/pkg/background/common"
	"github.com/kyverno/kyverno/pkg/background/gpol"
	"github.com/kyverno/kyverno/pkg/clients/dclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	fakediscovery "k8s.io/client-go/discovery/fake"
)

func generatedConfigMap(name, uid string, trigger kyvernov1.ResourceSpec) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": name, "namespace": trigger.Name},
	}}
	obj.SetUID(types.UID(uid))
	obj.SetResourceVersion("1")
	obj.SetLabels(map[string]string{
		kyverno.LabelAppManagedBy:          kyverno.ValueKyvernoApp,
		common.GeneratePolicyLabel:         "netpol",
		common.GenerateTriggerKindLabel:    trigger.Kind,
		common.GenerateTriggerNameLabel:    trigger.Name,
		common.GenerateTriggerNSLabel:      trigger.Namespace,
		common.GenerateTriggerUIDLabel:     string(trigger.UID),
		common.GenerateTriggerGroupLabel:   "",
		common.GenerateTriggerVersionLabel: "v1",
	})
	return obj
}

// One trigger that generates several downstreams (a Namespace that gets six
// network policies, say) must get one rule context in the synchronize
// UpdateRequest. Each rule context evaluates the policy for its trigger and
// writes every downstream of that trigger, so a rule context per downstream
// wrote each downstream N times per resync.
func TestCreateURForGeneratingPolicy_OneRuleContextPerTrigger(t *testing.T) {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	disco := dclient.NewFakeDiscoveryClient([]schema.GroupVersionResource{gvr})
	disco.AddGVRToGVKMapping(gvr, schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"})

	nsA := kyvernov1.ResourceSpec{APIVersion: "v1", Kind: "Namespace", Name: "team-a", UID: "ns-a"}
	nsB := kyvernov1.ResourceSpec{APIVersion: "v1", Kind: "Namespace", Name: "team-b", UID: "ns-b"}
	downstreamsA := []*unstructured.Unstructured{
		generatedConfigMap("one", "a-1", nsA),
		generatedConfigMap("two", "a-2", nsA),
		generatedConfigMap("three", "a-3", nsA),
	}
	downstreamsB := []*unstructured.Unstructured{
		generatedConfigMap("one", "b-1", nsB),
		generatedConfigMap("two", "b-2", nsB),
		generatedConfigMap("three", "b-3", nsB),
	}
	objects := make([]runtime.Object, 0, 6)
	for _, d := range append(append([]*unstructured.Unstructured{}, downstreamsA...), downstreamsB...) {
		objects = append(objects, d)
	}
	client, err := dclient.NewFakeClient(runtime.NewScheme(), map[schema.GroupVersionResource]string{gvr: "ConfigMapList"}, objects...)
	require.NoError(t, err)
	client.SetDiscovery(disco)
	// v1.19.2's WatchManager builds its REST mapper from the kube client's
	// discovery, so ConfigMaps must be listed there too.
	kubeDisco, ok := client.GetKubeClient().Discovery().(*fakediscovery.FakeDiscovery)
	require.True(t, ok)
	kubeDisco.Resources = []*metav1.APIResourceList{{
		GroupVersion: "v1",
		APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}}},
	}}

	wm := gpol.NewWatchManager(logr.Discard(), client)
	t.Cleanup(wm.StopWatchers)
	require.NoError(t, wm.SyncWatchers("netpol", &nsA, downstreamsA))
	require.NoError(t, wm.SyncWatchers("netpol", &nsB, downstreamsB))
	require.Len(t, wm.GetDownstreams("netpol"), 6)

	generator := &captureURGenerator{}
	pc := &policyController{client: client, urGenerator: generator, watchManager: wm, log: logr.Discard()}
	sync := true
	err = pc.createURForGeneratingPolicy(&policiesv1beta1.GeneratingPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "netpol"},
		Spec: policiesv1beta1.GeneratingPolicySpec{
			EvaluationConfiguration: &policiesv1beta1.GeneratingPolicyEvaluationConfiguration{
				SynchronizationConfiguration: &policiesv1beta1.SynchronizationConfiguration{Enabled: &sync},
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, generator.captured, 1)

	var got []types.UID
	for _, rc := range generator.captured[0].Spec.RuleContext {
		got = append(got, rc.Trigger.UID)
	}
	assert.ElementsMatch(t, []types.UID{"ns-a", "ns-b"}, got, "one rule context per trigger, not one per downstream")
}
