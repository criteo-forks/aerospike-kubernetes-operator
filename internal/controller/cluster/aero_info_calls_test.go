package cluster

import (
	"slices"
	"testing"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"

	asdbv1 "github.com/aerospike/aerospike-kubernetes-operator/v4/api/v1"
	"github.com/aerospike/aerospike-management-lib/deployment"
)

// TestQuiesceUndoPods_TargetsGivenPods checks that quiesce-undo is sent to
// exactly the given pods.
func TestQuiesceUndoPods_TargetsGivenPods(t *testing.T) {
	var got []string

	orig := infoQuiesceUndo

	t.Cleanup(func() { infoQuiesceUndo = orig })

	infoQuiesceUndo = func(_ logr.Logger, _ *as.ClientPolicy, hosts []*deployment.HostConn) error {
		for _, host := range hosts {
			got = append(got, host.ID)
		}

		return nil
	}

	r := &SingleClusterReconciler{
		aeroCluster: &asdbv1.AerospikeCluster{
			Spec: asdbv1.AerospikeClusterSpec{
				AerospikeConfig: &asdbv1.AerospikeConfigSpec{
					Value: map[string]interface{}{
						"network": map[string]interface{}{
							"service": map[string]interface{}{"port": float64(3000)},
						},
					},
				},
			},
		},
	}

	pod1 := testPod("aerocluster-10-0")
	pod1.Status.PodIP = "10.0.0.1"

	pod2 := testPod("aerocluster-10-1")
	pod2.Status.PodIP = "10.0.0.2"

	if err := r.quiesceUndoPods(as.NewClientPolicy(), []*corev1.Pod{&pod1, &pod2}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{"10.0.0.1:3000", "10.0.0.2:3000"}
	if !slices.Equal(got, want) {
		t.Fatalf("quiesce-undo sent to %v, want %v", got, want)
	}
}
