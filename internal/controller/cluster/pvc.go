package cluster

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	asdbv1 "github.com/aerospike/aerospike-kubernetes-operator/v4/api/v1"
	"github.com/aerospike/aerospike-kubernetes-operator/v4/pkg/utils"
)

func (r *SingleClusterReconciler) removePVCs(
	storage *asdbv1.AerospikeStorageSpec,
	pvcItems []corev1.PersistentVolumeClaim,
) error {
	deletedPVCs, err := r.removePVCsAsync(storage, pvcItems)
	if err != nil {
		return err
	}

	return r.waitForPVCTermination(deletedPVCs)
}

func (r *SingleClusterReconciler) removePVCsAsync(
	storage *asdbv1.AerospikeStorageSpec,
	pvcItems []corev1.PersistentVolumeClaim,
) ([]corev1.PersistentVolumeClaim, error) {
	var deletedPVCs []corev1.PersistentVolumeClaim

	for idx := range pvcItems {
		pvc := pvcItems[idx]
		if utils.IsPVCTerminating(&pvc) {
			continue
		}
		// Should we wait for delete?
		// Can we do it async in scaleDown

		// Check for path in pvc annotations. We put path annotation while creating statefulset
		pvcStorageVolName, ok := pvc.Annotations[storageVolumeAnnotationKey]
		if !ok {
			// Try legacy annotation name.
			pvcStorageVolName, ok = pvc.Annotations[storageVolumeLegacyAnnotationKey]
		}

		if !ok {
			err := fmt.Errorf(
				"PVC can not be removed, " +
					"it does not have storage-volume annotation",
			)
			r.Log.Error(
				err, "Failed to remove PVC", "PVC", pvc.Name, "annotations",
				pvc.Annotations,
			)

			continue
		}

		var cascadeDelete bool

		v := getPVCVolumeConfig(storage, pvcStorageVolName)
		if v == nil {
			if *pvc.Spec.VolumeMode == corev1.PersistentVolumeBlock {
				cascadeDelete = storage.BlockVolumePolicy.CascadeDelete
			} else {
				cascadeDelete = storage.FileSystemVolumePolicy.CascadeDelete
			}

			r.Log.Info(
				"PVC's volume not found in configured storage volumes. "+
					"Use storage level cascadeDelete policy",
				"PVC", pvc.Name, "volume", pvcStorageVolName, "cascadeDelete",
				cascadeDelete,
			)
		} else {
			cascadeDelete = v.CascadeDelete
		}

		if cascadeDelete {
			deletedPVCs = append(deletedPVCs, pvc)

			if err := r.Client.Delete(context.TODO(), &pvc); err != nil {
				return nil, fmt.Errorf(
					"could not delete pvc %s: %v", pvc.Name, err,
				)
			}

			r.Log.Info(
				"PVC removed", "PVC", pvc.Name, "PVCCascadeDelete",
				cascadeDelete,
			)
		} else {
			r.Log.Info(
				"PVC not removed", "PVC", pvc.Name, "PVCCascadeDelete",
				cascadeDelete,
			)
		}
	}

	return deletedPVCs, nil
}

// deleteLocalPVCs deletes PVCs which are created using local storage classes
// It considers the user given LocalStorageClasses list from spec to determine if a PVC is local or not.
func (r *SingleClusterReconciler) deleteLocalPVCs(rackState *RackState, pod *corev1.Pod) error {
	pvcItems, err := r.getPodsPVCList([]string{pod.Name}, rackState.Rack.ID)
	if err != nil {
		return fmt.Errorf("could not find pvc for pod %v: %v", pod.Name, err)
	}

	for idx := range pvcItems {
		pvcStorageClass := pvcItems[idx].Spec.StorageClassName
		if pvcStorageClass == nil {
			r.Log.Info("PVC does not have storageClass set, no need to delete PVC", "pvcName", pvcItems[idx].Name)

			continue
		}

		if utils.ContainsString(rackState.Rack.Storage.LocalStorageClasses, *pvcStorageClass) {
			if err := r.Client.Delete(context.TODO(), &pvcItems[idx]); err != nil && !errors.IsNotFound(err) {
				return fmt.Errorf(
					"could not delete pvc %s: %v", pvcItems[idx].Name, err,
				)
			}
		}
	}

	return nil
}

func (r *SingleClusterReconciler) waitForPVCTermination(deletedPVCs []corev1.PersistentVolumeClaim) error {
	if len(deletedPVCs) == 0 {
		return nil
	}

	// Wait for the PVCs to actually be deleted.
	pollAttempts := 15
	sleepInterval := time.Second * 20

	pending := false
	for i := 0; i < pollAttempts; i++ {
		pending = false

		existingPVCs, err := r.getClusterPVCList()
		if err != nil {
			return err
		}

		for deletedIdx := range deletedPVCs {
			pvc := deletedPVCs[deletedIdx]
			found := false

			for existingIdx := range existingPVCs {
				if existingPVCs[existingIdx].Name == pvc.Name {
					r.Log.Info("Waiting for PVC termination", "PVC", pvc.Name)

					found = true

					break
				}
			}

			if found {
				pending = true
				break
			}
		}

		if !pending {
			// All to-delete PVCs are deleted.
			break
		}

		// Wait for some more time.
		time.Sleep(sleepInterval)
	}

	if pending {
		return fmt.Errorf("PVC termination timed out PVC: %v", deletedPVCs)
	}

	return nil
}

func (r *SingleClusterReconciler) getClusterPVCList() (
	[]corev1.PersistentVolumeClaim, error,
) {
	// List the pvc for this aeroCluster's statefulset
	pvcList := &corev1.PersistentVolumeClaimList{}
	labelSelector := labels.SelectorFromSet(utils.LabelsForAerospikeCluster(r.aeroCluster.Name))
	listOps := &client.ListOptions{
		Namespace: r.aeroCluster.Namespace, LabelSelector: labelSelector,
	}

	if err := r.Client.List(context.TODO(), pvcList, listOps); err != nil {
		return nil, err
	}

	return pvcList.Items, nil
}

func (r *SingleClusterReconciler) getRackPVCList(rackID int) (
	[]corev1.PersistentVolumeClaim, error,
) {
	// List the pvc for this aeroCluster's statefulset
	pvcList := &corev1.PersistentVolumeClaimList{}
	labelSelector := labels.SelectorFromSet(
		utils.LabelsForAerospikeClusterRack(
			r.aeroCluster.Name, rackID,
		),
	)
	listOps := &client.ListOptions{
		Namespace: r.aeroCluster.Namespace, LabelSelector: labelSelector,
	}

	if err := r.Client.List(context.TODO(), pvcList, listOps); err != nil {
		return nil, err
	}

	return pvcList.Items, nil
}

func getPVCVolumeConfig(
	storage *asdbv1.AerospikeStorageSpec, pvcStorageVolName string,
) *asdbv1.VolumeSpec {
	volumes := storage.Volumes
	for idx := range volumes {
		v := &volumes[idx]
		if pvcStorageVolName == v.Name {
			return v
		}
	}

	return nil
}

// cleanupRemovedPVCs deletes the removed PVCs: the PVCs of persistent volumes
// removed from a rack storage. The StatefulSet is recreated without their claim
// template, but the existing PVCs are not deleted.
//
// It must run at the end of a successful reconcile: every rack is reconciled
// and all pods were ready. It does nothing while pods are ignored, as the
// cluster is not in a steady state then.
//
// A PVC failing a check is kept, and checked again at the next reconcile,
// which only a spec change or an operator restart triggers.
func (r *SingleClusterReconciler) cleanupRemovedPVCs(
	rackStateList []RackState, ignorablePodNames sets.Set[string],
) error {
	if len(ignorablePodNames) != 0 {
		return nil
	}

	for _, rackState := range rackStateList {
		if err := r.cleanupRackRemovedPVCs(&rackState); err != nil {
			return fmt.Errorf("rack %d: %w", rackState.Rack.ID, err)
		}
	}

	return nil
}

func (r *SingleClusterReconciler) cleanupRackRemovedPVCs(rackState *RackState) error {
	sts, err := r.getSTS(rackState)
	if err != nil {
		// A rack added since the racks were reconciled has no StatefulSet yet.
		if errors.IsNotFound(err) {
			return nil
		}

		return err
	}

	pvcs, err := r.getRackPVCList(rackState.Rack.ID)
	if err != nil {
		return err
	}

	removedPVCs := getRemovedPVCs(&rackState.Rack.Storage, sts, pvcs)
	if len(removedPVCs) == 0 {
		return nil
	}

	podList, err := r.getRackPodList(rackState.Rack.ID)
	if err != nil {
		return err
	}

	for _, pvc := range removedPVCs {
		if ok, reason := canDeleteRemovedPVC(pvc, podList.Items); !ok {
			r.Log.Info("PVC of removed persistent volume kept", "PVC", pvc.Name, "reason", reason)
			continue
		}

		// The volume is no longer in the rack storage: removePVCsAsync applies
		// the storage level cascadeDelete policy of the PVC volume mode, and
		// returns no PVC if the policy keeps it.
		deleted, err := r.removePVCsAsync(&rackState.Rack.Storage, []corev1.PersistentVolumeClaim{*pvc})
		if err != nil {
			return err
		}

		if len(deleted) != 0 {
			r.Recorder.Eventf(
				r.aeroCluster, corev1.EventTypeNormal, "RemovedPVCDeleted",
				"[rack-%d] Deleted PVC %s/%s of a persistent volume removed from the rack storage",
				rackState.Rack.ID, pvc.Namespace, pvc.Name,
			)
		}
	}

	return nil
}

// getRemovedPVCs returns the removed PVCs, pointing into pvcs: those whose
// volume is neither in the rack storage spec nor in the StatefulSet claim
// templates, and that are not already terminating. The volume is the
// storage-volume annotation: a PVC without it is never returned. The legacy
// storage-path annotation holds a path, not a volume.
func getRemovedPVCs(
	storage *asdbv1.AerospikeStorageSpec, sts *appsv1.StatefulSet, pvcs []corev1.PersistentVolumeClaim,
) []*corev1.PersistentVolumeClaim {
	claimTemplates := sets.New[string]()
	for idx := range sts.Spec.VolumeClaimTemplates {
		claimTemplates.Insert(sts.Spec.VolumeClaimTemplates[idx].Name)
	}

	removedPVCs := make([]*corev1.PersistentVolumeClaim, 0, len(pvcs))

	for idx := range pvcs {
		pvc := &pvcs[idx]

		// Skip a PVC whose volume is unknown (no annotation), that is already
		// being deleted, or whose volume is still in the rack storage spec or
		// still a StatefulSet claim template (StatefulSet not replaced yet).
		volName := pvc.Annotations[storageVolumeAnnotationKey]
		if volName == "" || utils.IsPVCTerminating(pvc) ||
			getPVCVolumeConfig(storage, volName) != nil || claimTemplates.Has(volName) {
			continue
		}

		removedPVCs = append(removedPVCs, pvc)
	}

	return removedPVCs
}

// canDeleteRemovedPVC returns true if a removed PVC can be deleted, that is
// when its pod runs without it. Otherwise, it returns false and the reason to
// keep it.
func canDeleteRemovedPVC(pvc *corev1.PersistentVolumeClaim, pods []corev1.Pod) (ok bool, reason string) {
	volName := pvc.Annotations[storageVolumeAnnotationKey]

	// Kubernetes names a StatefulSet PVC <claim template>-<StatefulSet>-<ordinal>,
	// that is <claim template>-<pod>, and the operator names claim templates after
	// volumes. A PVC not named so matches no pod, and is kept.
	var pod *corev1.Pod

	for idx := range pods {
		if pvc.Name == volName+"-"+pods[idx].Name {
			pod = &pods[idx]
			break
		}
	}

	switch {
	case pod == nil:
		return false, "pod not found"
	// Phase Running implies the pod is scheduled on a node.
	case !utils.IsPodRunningAndReady(pod) || !isPodReadyConditionTrue(pod):
		return false, "pod not running and ready"
	// Pod volumes are immutable: a running pod not referencing the PVC cannot use it.
	case isClaimInPodVolumes(pod, pvc.Name):
		return false, "pod still references the PVC"
	}

	return true, ""
}

// isPodReadyConditionTrue checks the pod Ready condition, which
// utils.IsPodRunningAndReady does not look at: it only checks containers.
func isPodReadyConditionTrue(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}

	return false
}

func isClaimInPodVolumes(pod *corev1.Pod, claimName string) bool {
	for idx := range pod.Spec.Volumes {
		if pvcSource := pod.Spec.Volumes[idx].PersistentVolumeClaim; pvcSource != nil &&
			pvcSource.ClaimName == claimName {
			return true
		}
	}

	return false
}
