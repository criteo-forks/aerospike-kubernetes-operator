package cluster

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	asdbv1 "github.com/aerospike/aerospike-kubernetes-operator/v4/api/v1"
	"github.com/aerospike/aerospike-kubernetes-operator/v4/pkg/utils"
)

const (
	testNamespace = "test-ns"
	testSTSName   = "aerocluster-10"
)

func testSTS(claimTemplates ...string) *appsv1.StatefulSet {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: testSTSName, Namespace: testNamespace},
	}

	for _, name := range claimTemplates {
		sts.Spec.VolumeClaimTemplates = append(
			sts.Spec.VolumeClaimTemplates, corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}},
		)
	}

	return sts
}

func testPVC(name, volName string) corev1.PersistentVolumeClaim {
	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
	}

	if volName != "" {
		pvc.Annotations = map[string]string{storageVolumeAnnotationKey: volName}
	}

	return pvc
}

// testPod returns a running and ready pod.
func testPod(name string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "aerospike-server", Ready: true}},
		},
	}
}

func pvcNames(pvcs []corev1.PersistentVolumeClaim) []string {
	names := make([]string, 0, len(pvcs))
	for idx := range pvcs {
		names = append(names, pvcs[idx].Name)
	}

	return names
}

// TestGetRemovedPVCs covers which PVCs are removed PVCs: only those of a volume
// absent from both the rack storage spec and the StatefulSet claim templates,
// named by the storage-volume annotation, not terminating.
func TestGetRemovedPVCs(t *testing.T) {
	storage := &asdbv1.AerospikeStorageSpec{
		Volumes: []asdbv1.VolumeSpec{{Name: "in-spec"}, {Name: "added"}},
	}
	// The StatefulSet is not replaced yet: "in-sts" is still a claim template,
	// "added" is not one yet.
	sts := testSTS("in-spec", "in-sts")

	legacy := testPVC("legacy-aerocluster-10-0", "")
	legacy.Annotations = map[string]string{storageVolumeLegacyAnnotationKey: "/opt/aerospike/data"}

	terminating := testPVC("removed-aerocluster-10-1", "removed")
	terminating.DeletionTimestamp = &metav1.Time{}

	testCases := []struct {
		pvc      corev1.PersistentVolumeClaim
		name     string
		selected bool
	}{
		{name: "volume removed from spec and templates", pvc: testPVC("removed-aerocluster-10-0", "removed"), selected: true},
		{name: "legacy storage-path annotation only", pvc: legacy},
		{name: "volume still in spec", pvc: testPVC("in-spec-aerocluster-10-0", "in-spec")},
		{name: "volume added in spec, not yet a claim template", pvc: testPVC("added-aerocluster-10-0", "added")},
		{name: "volume still in StatefulSet claim templates", pvc: testPVC("in-sts-aerocluster-10-0", "in-sts")},
		{name: "missing annotation", pvc: testPVC("removed-aerocluster-10-0", "")},
		{name: "empty annotation", pvc: func() corev1.PersistentVolumeClaim {
			pvc := testPVC("removed-aerocluster-10-0", "")
			pvc.Annotations = map[string]string{storageVolumeAnnotationKey: ""}

			return pvc
		}()},
		{name: "already terminating", pvc: terminating},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := getRemovedPVCs(storage, sts, []corev1.PersistentVolumeClaim{tc.pvc})
			if selected := len(got) == 1; selected != tc.selected {
				t.Errorf("getRemovedPVCs() selected=%v, want %v", selected, tc.selected)
			}
		})
	}
}

// TestCanDeleteRemovedPVC covers the pod conditions required before a
// removed PVC is deleted.
func TestCanDeleteRemovedPVC(t *testing.T) {
	const (
		podName = "aerocluster-10-1"
		pvcName = "removed-aerocluster-10-1"
	)

	notReady := testPod(podName)
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse

	containerNotReady := testPod(podName)
	containerNotReady.Status.ContainerStatuses[0].Ready = false

	terminating := testPod(podName)
	terminating.DeletionTimestamp = &metav1.Time{}

	unscheduled := testPod(podName)
	unscheduled.Status = corev1.PodStatus{Phase: corev1.PodPending}

	mountsClaim := testPod(podName)
	mountsClaim.Spec.Volumes = []corev1.Volume{{
		Name: "removed",
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
		},
	}}

	testCases := []struct {
		name       string
		pvc        corev1.PersistentVolumeClaim
		pods       []corev1.Pod
		wantDelete bool
	}{
		{
			// Also the state of orphans left by older operator versions.
			name:       "restarted pod without the claim",
			pvc:        testPVC(pvcName, "removed"),
			pods:       []corev1.Pod{testPod(podName)},
			wantDelete: true,
		},
		{
			name: "pod Ready condition false",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{notReady},
		},
		{
			name: "pod container not ready",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{containerNotReady},
		},
		{
			name: "pod terminating",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{terminating},
		},
		{
			name: "pod pending without a node",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{unscheduled},
		},
		{
			name: "pod spec still references the claim",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{mountsClaim},
		},
		{
			name: "no pod for the PVC",
			pvc:  testPVC(pvcName, "removed"),
			pods: []corev1.Pod{testPod("aerocluster-10-0")},
		},
		{
			name: "ordinal 11 PVC is not matched to pod ordinal 1",
			pvc:  testPVC("removed-aerocluster-10-11", "removed"),
			pods: []corev1.Pod{testPod(podName)},
		},
		{
			name:       "ordinal 1 PVC is matched to pod ordinal 1 only",
			pvc:        testPVC(pvcName, "removed"),
			pods:       []corev1.Pod{testPod("aerocluster-10-11"), testPod(podName)},
			wantDelete: true,
		},
		{
			name: "rack 110 PVC is not matched to a rack 10 pod",
			pvc:  testPVC("removed-aerocluster-110-1", "removed"),
			pods: []corev1.Pod{testPod(podName)},
		},
		{
			// The PVC name ends with the pod name, but not as "<volume>-<pod>".
			name: "name suffix match without exact match",
			pvc:  testPVC("removed-x"+podName, "removed"),
			pods: []corev1.Pod{testPod(podName)},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ok, reason := canDeleteRemovedPVC(&tc.pvc, tc.pods)
			if ok != tc.wantDelete || ok == (reason != "") {
				t.Errorf("canDeleteRemovedPVC() = %v, %q, want %v", ok, reason, tc.wantDelete)
			}
		})
	}
}

// TestRemovePVCsAsyncRemovedPVCPolicy covers the cascadeDelete resolution
// used for a PVC whose volume is no longer in the storage spec: the storage
// level block or filesystem policy, according to the PVC volume mode.
func TestRemovePVCsAsyncRemovedPVCPolicy(t *testing.T) {
	testCases := []struct {
		name        string
		volumeMode  corev1.PersistentVolumeMode
		blockDelete bool
		fsDelete    bool
		wantDeleted bool
	}{
		{name: "block, block policy true", volumeMode: corev1.PersistentVolumeBlock, blockDelete: true, wantDeleted: true},
		{name: "block, block policy false", volumeMode: corev1.PersistentVolumeBlock, fsDelete: true},
		{name: "filesystem, filesystem policy true", volumeMode: corev1.PersistentVolumeFilesystem, fsDelete: true,
			wantDeleted: true},
		{name: "filesystem, filesystem policy false", volumeMode: corev1.PersistentVolumeFilesystem, blockDelete: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pvc := testPVC("removed-aerocluster-10-0", "removed")
			pvc.Spec.VolumeMode = &tc.volumeMode

			r := &SingleClusterReconciler{
				Client: fake.NewClientBuilder().WithObjects(pvc.DeepCopy()).Build(),
			}

			storage := &asdbv1.AerospikeStorageSpec{
				BlockVolumePolicy:      asdbv1.AerospikePersistentVolumePolicySpec{CascadeDelete: tc.blockDelete},
				FileSystemVolumePolicy: asdbv1.AerospikePersistentVolumePolicySpec{CascadeDelete: tc.fsDelete},
			}

			deleted, err := r.removePVCsAsync(storage, []corev1.PersistentVolumeClaim{pvc})
			if err != nil {
				t.Fatalf("removePVCsAsync() error: %v", err)
			}

			if gotDeleted := len(deleted) == 1; gotDeleted != tc.wantDeleted {
				t.Errorf("removePVCsAsync() deleted=%v, want %v", pvcNames(deleted), tc.wantDeleted)
			}

			err = r.Get(context.TODO(), types.NamespacedName{Namespace: testNamespace, Name: pvc.Name},
				&corev1.PersistentVolumeClaim{})
			if exists := !errors.IsNotFound(err); exists == tc.wantDeleted {
				t.Errorf("PVC exists=%v after removePVCsAsync(), want %v (get error: %v)", exists, !tc.wantDeleted, err)
			}
		})
	}
}

// TestCleanupRemovedPVCs runs the cleanup on one rack, through a fake
// API server: only the PVC of a removed volume whose pod runs without it is
// deleted, nothing is deleted while pods are ignored or without StatefulSet,
// and a failed deletion is returned as an error.
func TestCleanupRemovedPVCs(t *testing.T) {
	const clusterName = "aerocluster" // Rack 10 StatefulSet: testSTSName.

	blockMode := corev1.PersistentVolumeBlock
	rackLabels := utils.LabelsForAerospikeClusterRack(clusterName, 10)

	rackPVC := func(name, volName string) *corev1.PersistentVolumeClaim {
		pvc := testPVC(name, volName)
		pvc.Labels = rackLabels
		pvc.Spec.VolumeMode = &blockMode

		return &pvc
	}

	rackPod := func(name string, claimNames ...string) *corev1.Pod {
		pod := testPod(name)
		pod.Labels = rackLabels

		for _, claimName := range claimNames {
			pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
				Name: claimName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName},
				},
			})
		}

		return &pod
	}

	rackObjects := []client.Object{
		rackPod("aerocluster-10-0", "kept-aerocluster-10-0"),
		rackPod("aerocluster-10-1", "kept-aerocluster-10-1", "removed-aerocluster-10-1"),
		rackPVC("kept-aerocluster-10-0", "kept"),
		rackPVC("kept-aerocluster-10-1", "kept"),
		rackPVC("removed-aerocluster-10-0", "removed"), // Pod restarted without it: deleted.
		rackPVC("removed-aerocluster-10-1", "removed"), // Pod not restarted yet: kept.
		rackPVC("removed-aerocluster-10-2", "removed"), // No pod: kept.
	}
	allPVCs := []string{
		"kept-aerocluster-10-0", "kept-aerocluster-10-1",
		"removed-aerocluster-10-0", "removed-aerocluster-10-1", "removed-aerocluster-10-2",
	}

	apiError := errors.NewInternalError(context.DeadlineExceeded)

	testCases := []struct {
		intercept  interceptor.Funcs
		name       string
		wantEvent  string
		ignorable  []string
		wantPVCs   []string
		withoutSTS bool
		wantErr    bool
	}{
		{
			name: "deletes only the PVC of a removed volume whose pod runs without it",
			wantPVCs: []string{
				"kept-aerocluster-10-0", "kept-aerocluster-10-1",
				"removed-aerocluster-10-1", "removed-aerocluster-10-2",
			},
			wantEvent: "RemovedPVCDeleted",
		},
		{
			name:      "nothing while pods are ignored",
			ignorable: []string{"aerocluster-10-1"},
			wantPVCs:  allPVCs,
		},
		{
			name:       "nothing without StatefulSet",
			withoutSTS: true,
			wantPVCs:   allPVCs,
		},
		{
			name: "failed deletion returned as an error",
			intercept: interceptor.Funcs{
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					return apiError
				},
			},
			wantPVCs: allPVCs,
			wantErr:  true,
		},
		{
			name: "failed StatefulSet read returned as an error",
			intercept: interceptor.Funcs{
				Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return apiError
				},
			},
			wantPVCs: allPVCs,
			wantErr:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			objects := make([]client.Object, 0, len(rackObjects)+1)
			for _, obj := range rackObjects {
				objects = append(objects, obj.DeepCopyObject().(client.Object))
			}

			if !tc.withoutSTS {
				objects = append(objects, testSTS("kept"))
			}

			recorder := record.NewFakeRecorder(10)
			r := &SingleClusterReconciler{
				Client:   fake.NewClientBuilder().WithObjects(objects...).WithInterceptorFuncs(tc.intercept).Build(),
				Recorder: recorder,
				aeroCluster: &asdbv1.AerospikeCluster{
					ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: testNamespace},
				},
			}

			rackState := RackState{Rack: &asdbv1.Rack{ID: 10, Storage: asdbv1.AerospikeStorageSpec{
				BlockVolumePolicy: asdbv1.AerospikePersistentVolumePolicySpec{CascadeDelete: true},
				Volumes:           []asdbv1.VolumeSpec{{Name: "kept"}},
			}}}

			err := r.cleanupRemovedPVCs([]RackState{rackState}, sets.New(tc.ignorable...))
			if (err != nil) != tc.wantErr {
				t.Errorf("cleanupRemovedPVCs() error=%v, want error %v", err, tc.wantErr)
			}

			pvcList := &corev1.PersistentVolumeClaimList{}
			if err := r.List(context.TODO(), pvcList); err != nil {
				t.Fatalf("List PVCs: %v", err)
			}

			if got := pvcNames(pvcList.Items); !sets.New(got...).Equal(sets.New(tc.wantPVCs...)) {
				t.Errorf("remaining PVCs=%v, want %v", got, tc.wantPVCs)
			}

			var events []string
			for len(recorder.Events) > 0 {
				events = append(events, <-recorder.Events)
			}

			if tc.wantEvent == "" && len(events) != 0 || tc.wantEvent != "" &&
				(len(events) != 1 || !strings.Contains(events[0], tc.wantEvent)) {
				t.Errorf("events=%v, want only %q", events, tc.wantEvent)
			}
		})
	}
}
