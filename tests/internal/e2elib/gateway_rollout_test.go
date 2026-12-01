// Copyright Envoy AI Gateway Authors
// SPDX-License-Identifier: Apache-2.0
// The full text of the Apache license is available in the LICENSE file at
// the root of the repo.

package e2elib

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGatewayPodStartsTerminatingDuringReadyWait(t *testing.T) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("requires kubectl")
	}
	pod := func(name string, ready corev1.ConditionStatus) corev1.Pod {
		return corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{"gateway": "test"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "envoy"}, {Name: "ai-gateway-extproc"}}},
			Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}}},
		}
	}
	starting := pod("original", corev1.ConditionFalse)
	draining := pod("original", corev1.ConditionTrue)
	ts := metav1.Now()
	draining.DeletionTimestamp = &ts
	replacement := pod("replacement", corev1.ConditionTrue)
	for _, tc := range []struct {
		name  string
		lists [][]corev1.Pod
	}{
		{"stable_ready_pod", [][]corev1.Pod{{replacement}}},
		{"pod_starts_terminating", [][]corev1.Pod{{starting}, {draining, replacement}, {replacement}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			latest := serveGatewayPodLists(t, tc.lists)
			RequireWaitForGatewayPodReadyWithNamespace(t, "default", "gateway=test")
			require.NotZero(t, latest.Load(), "the helper must read the pod list")
			for _, p := range tc.lists[latest.Load()-1] {
				require.Nilf(t, p.DeletionTimestamp, "helper returned while pod %q was terminating", p.Name)
				require.Equal(t, corev1.ConditionTrue, p.Status.Conditions[0].Status)
			}
		})
	}
}

// Advance the rollout only on a new selector-wide list. A readiness watch or a
// lookup by name observes the same pods as the list that initiated it.
func serveGatewayPodLists(t *testing.T, lists [][]corev1.Pod) *atomic.Int32 {
	t.Helper()
	const pods = "/api/v1/namespaces/default/pods"
	var latest atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var value any
		switch r.URL.Path {
		case "/api":
			value = metav1.APIVersions{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIVersions"}, Versions: []string{"v1"}}
		case "/apis":
			value = metav1.APIGroupList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIGroupList"}}
		case "/api/v1":
			value = metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", SingularName: "pod", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list", "watch"}}}}
		default:
			if r.URL.Path != pods && !strings.HasPrefix(r.URL.Path, pods+"/") {
				http.NotFound(w, r)
				return
			}
			q := r.URL.Query()
			index := latest.Load()
			if r.URL.Path == pods && q.Get("labelSelector") == "gateway=test" && q.Get("fieldSelector") == "" && q.Get("watch") != "true" {
				index = min(index+1, int32(len(lists)))
				latest.Store(index)
				t.Logf("kubectl read rollout snapshot %d", index)
			}
			if index == 0 {
				http.Error(w, "expected a label-selected pod list first", http.StatusBadRequest)
				return
			}
			if q.Get("watch") == "true" {
				// The snapshot stays unchanged until the next selector-wide list.
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return
			}
			rv := fmt.Sprint(index)
			list := corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, ListMeta: metav1.ListMeta{ResourceVersion: rv}}
			for _, p := range lists[index-1] {
				p.ResourceVersion = rv
				if r.URL.Path == pods+"/"+p.Name {
					value = p
					break
				}
				if field := q.Get("fieldSelector"); field == "" || field == "metadata.name="+p.Name {
					list.Items = append(list.Items, p)
				}
			}
			if value == nil {
				if r.URL.Path != pods {
					http.NotFound(w, r)
					return
				}
				value = list
			}
		}
		_ = json.NewEncoder(w).Encode(value)
	}))
	t.Cleanup(server.Close)
	config := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(config, fmt.Appendf(nil, `{"apiVersion":"v1","kind":"Config","clusters":[{"name":"test","cluster":{"server":%q}}],"contexts":[{"name":"test","context":{"cluster":"test"}}],"current-context":"test"}`, server.URL), 0o600))
	t.Setenv("KUBECONFIG", config)
	return &latest
}
