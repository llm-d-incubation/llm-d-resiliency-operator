// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//nolint:testpackage // The test builds the workload from its unexported Kubernetes clients.
package lws

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func testPod(annotations map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ns", Name: "pod-0", UID: types.UID("u1"), Annotations: annotations,
	}}
}

func TestSetActivePortsWritesSortedPorts(t *testing.T) {
	t.Parallel()
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(testPod(nil)).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "pod-0", UID: "u1"}, []int{8002, 8000, 8001, 8001})
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{}
	if err := apiClient.Get(t.Context(), client.ObjectKeyFromObject(testPod(nil)), pod); err != nil {
		t.Fatal(err)
	}
	if got := pod.Annotations[activePortsAnnotation]; got != "8000,8001,8002" {
		t.Fatalf("annotation %q, want sorted ports", got)
	}
}

func TestSetActivePortsIsIdempotent(t *testing.T) {
	t.Parallel()
	pod := testPod(nil)
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}
	ref := workload.PodRef{Name: "pod-0", UID: "u1"}
	if err := wl.SetActivePorts(t.Context(), ref, []int{8000}); err != nil {
		t.Fatal(err)
	}
	before := &corev1.Pod{}
	if err := apiClient.Get(t.Context(), client.ObjectKeyFromObject(pod), before); err != nil {
		t.Fatal(err)
	}
	if err := wl.SetActivePorts(t.Context(), ref, []int{8000}); err != nil {
		t.Fatal(err)
	}
	after := &corev1.Pod{}
	if err := apiClient.Get(t.Context(), client.ObjectKeyFromObject(pod), after); err != nil {
		t.Fatal(err)
	}
	if before.ResourceVersion != after.ResourceVersion {
		t.Fatalf("second call rewrote the Pod: %s -> %s", before.ResourceVersion, after.ResourceVersion)
	}
}

func TestSetActivePortsClosesWithEmptyList(t *testing.T) {
	t.Parallel()
	pod := testPod(map[string]string{activePortsAnnotation: "8000"})
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	if err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "pod-0", UID: "u1"}, nil); err != nil {
		t.Fatal(err)
	}
	got := &corev1.Pod{}
	if err := apiClient.Get(t.Context(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatal(err)
	}
	if value, ok := got.Annotations[activePortsAnnotation]; !ok || value != "" {
		t.Fatalf("annotation %q present %t, want an empty value", value, ok)
	}
}

func TestSetActivePortsIgnoresReplacement(t *testing.T) {
	t.Parallel()
	pod := testPod(nil)
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	if err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "pod-0", UID: "u2"}, []int{8000}); err != nil {
		t.Fatal(err)
	}
	got := &corev1.Pod{}
	if err := apiClient.Get(t.Context(), client.ObjectKeyFromObject(pod), got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Annotations[activePortsAnnotation]; ok {
		t.Fatal("a late call wrote the replacement Pod")
	}
}

func TestSetActivePortsIgnoresMissingPod(t *testing.T) {
	t.Parallel()
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	if err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "gone", UID: "u1"}, []int{8000}); err != nil {
		t.Fatal(err)
	}
}

func TestSetActivePortsTreatsConflictAsDone(t *testing.T) {
	t.Parallel()
	pod := testPod(nil)
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(pod).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "pod-0", errors.New("conflict"))
		},
	}).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	if err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "pod-0", UID: "u1"}, []int{8000}); err != nil {
		t.Fatal(err)
	}
}

func TestSetActivePortsRejectsInvalidPort(t *testing.T) {
	t.Parallel()
	apiClient := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(testPod(nil)).Build()
	wl := &Workload{reader: apiClient, writer: apiClient, namespace: "ns", name: "group"}

	if err := wl.SetActivePorts(t.Context(), workload.PodRef{Name: "pod-0", UID: "u1"}, []int{0}); err == nil {
		t.Fatal("want an error for port 0")
	}
}
