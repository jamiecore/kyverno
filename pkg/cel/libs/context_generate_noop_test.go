package libs

import (
	"context"
	"testing"

	"github.com/kyverno/kyverno/pkg/clients/dclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// writeCountingClient counts the writes GenerateResources sends for a
// downstream that already exists.
type writeCountingClient struct {
	dclient.Interface
	updates int
	applies int
}

func (c *writeCountingClient) UpdateResource(ctx context.Context, apiVersion, kind, namespace string, obj interface{}, dryRun bool, subresources ...string) (*unstructured.Unstructured, error) {
	c.updates++
	return c.Interface.UpdateResource(ctx, apiVersion, kind, namespace, obj, dryRun, subresources...)
}

func (c *writeCountingClient) ApplyResource(ctx context.Context, apiVersion, kind, namespace, name string, obj interface{}, dryRun bool, fieldManager string, subresources ...string) (*unstructured.Unstructured, error) {
	c.applies++
	return c.Interface.ApplyResource(ctx, apiVersion, kind, namespace, name, obj, dryRun, fieldManager, subresources...)
}

func noopTestConfigMap(quota string) map[string]any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "data",
			"namespace": "tenant-ns",
			"labels":    map[string]any{"app.kubernetes.io/part-of": "quota"},
		},
		"data": map[string]any{"quota": quota},
	}
}

func newNoopTestProvider(t *testing.T) (*contextProvider, *writeCountingClient) {
	t.Helper()
	base, err := dclient.NewFakeClient(runtime.NewScheme(), nil)
	require.NoError(t, err)
	base.SetDiscovery(dclient.NewFakeDiscoveryClient(nil))
	counting := &writeCountingClient{Interface: base}
	cp := &contextProvider{client: counting, restMapper: generateTestRESTMapper()}
	return cp, counting
}

// reconcile runs one generate evaluation for the same trigger, the way the
// background controller does for every synchronize / generateExisting pass.
func reconcile(t *testing.T, cp *contextProvider, data map[string]any) {
	t.Helper()
	cp.ClearGeneratedResources()
	cp.SetGenerateContext("test-gpol", "", "trigger", "", "v1", "", "Namespace", "trigger-uid", false, false)
	require.NoError(t, cp.GenerateResources("tenant-ns", []map[string]any{data}))
	require.Len(t, cp.GetGeneratedResources(), 1)
}

// A background re-evaluation that renders exactly what is stored must not
// write the downstream. Every hourly pass used to send an UPDATE per
// downstream (more with duplicate rule contexts and UR retries) that changed
// nothing.
func TestGenerateResources_UnchangedDownstreamIsNotRewritten(t *testing.T) {
	cp, counting := newNoopTestProvider(t)

	reconcile(t, cp, noopTestConfigMap("10")) // first pass creates the downstream
	reconcile(t, cp, noopTestConfigMap("10")) // second pass: nothing changed
	reconcile(t, cp, noopTestConfigMap("10")) // third pass: nothing changed

	assert.Equal(t, 0, counting.updates, "re-evaluating an unchanged downstream must not send an UPDATE")
	assert.Equal(t, 0, counting.applies)
}

// The skip must not hide a real change: new rendered content is still written.
func TestGenerateResources_ChangedDownstreamIsStillUpdated(t *testing.T) {
	cp, counting := newNoopTestProvider(t)

	reconcile(t, cp, noopTestConfigMap("10"))
	reconcile(t, cp, noopTestConfigMap("50"))

	assert.Equal(t, 1, counting.updates)
	stored, err := counting.GetResource(t.Context(), "v1", "ConfigMap", "tenant-ns", "data")
	require.NoError(t, err)
	quota, _, _ := unstructured.NestedString(stored.Object, "data", "quota")
	assert.Equal(t, "50", quota)
}

func TestDownstreamUpToDate(t *testing.T) {
	base := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "autoscaling.k8s.io/v1",
			"kind":       "VerticalPodAutoscaler",
			"metadata": map[string]any{
				"name":      "vpa",
				"namespace": "ns",
				"labels":    map[string]any{"app.kubernetes.io/managed-by": "kyverno"},
			},
			"spec": map[string]any{
				"targetRef":    map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "name": "app"},
				"updatePolicy": map[string]any{"updateMode": "Off"},
				"replicas":     int64(2),
			},
		}}
	}
	stored := func(mutate func(*unstructured.Unstructured)) *unstructured.Unstructured {
		obj := base()
		obj.SetUID("uid")
		obj.SetResourceVersion("42")
		obj.SetGeneration(1)
		obj.SetManagedFields(nil)
		obj.Object["status"] = map[string]any{"recommendation": map[string]any{"cpu": "10m"}}
		if mutate != nil {
			mutate(obj)
		}
		return obj
	}
	tests := []struct {
		name     string
		desired  func() *unstructured.Unstructured
		existing *unstructured.Unstructured
		want     bool
	}{
		{"same content, server metadata and foreign status ignored", base, stored(nil), true},
		{"number type differs only in Go type", func() *unstructured.Unstructured {
			d := base()
			_ = unstructured.SetNestedField(d.Object, float64(2), "spec", "replicas")
			return d
		}, stored(nil), true},
		{"spec changed", base, stored(func(o *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(o.Object, "Auto", "spec", "updatePolicy", "updateMode")
		}), false},
		{"field present only on the stored object (default or drift)", base, stored(func(o *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(o.Object, "Auto", "spec", "extra")
		}), false},
		{"label drift", base, stored(func(o *unstructured.Unstructured) {
			o.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "someone-else"})
		}), false},
		{"annotation added by someone else", base, stored(func(o *unstructured.Unstructured) {
			o.SetAnnotations(map[string]string{"a": "b"})
		}), false},
		{"finalizer added by someone else", base, stored(func(o *unstructured.Unstructured) {
			o.SetFinalizers([]string{"example.com/f"})
		}), false},
		{"rendered status is compared", func() *unstructured.Unstructured {
			d := base()
			d.Object["status"] = map[string]any{"phase": "Ready"}
			return d
		}, stored(nil), false},
		{"nil existing", base, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, downstreamUpToDate(tt.desired(), tt.existing))
		})
	}
}
