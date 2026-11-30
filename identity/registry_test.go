package identity

import (
	"errors"
	"testing"
	"time"
)

func testInstance(node string, cgroup, generation uint64, start time.Time, pod, controller string) Instance {
	return Instance{
		Key:  InstanceKey{Node: node, CgroupID: cgroup, Generation: generation},
		Name: "worker", StartedAt: start,
		Workload: WorkloadRef{Namespace: "prod", PodUID: pod, PodName: "pod", ControllerUID: controller, ControllerName: "deploy", ContainerName: "app"},
		Source:   "test",
	}
}

func TestRegistrySeparatesReusedCgroupGenerations(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	first := testInstance("node-a", 77, 1, start, "pod-old", "ctl-old")
	registered, _, err := registry.Register(first)
	if err != nil {
		t.Fatal(err)
	}
	finished := start.Add(30 * time.Second)
	if _, err := registry.Finish(registered.Key, finished); err != nil {
		t.Fatal(err)
	}
	second := testInstance("node-a", 77, 2, finished, "pod-new", "ctl-new")
	if _, _, err := registry.Register(second); err != nil {
		t.Fatal(err)
	}
	old := registry.Resolve("node-a", 77, start.Add(5*time.Second))
	if old.State != Resolved || old.Instance.Key.Generation != 1 {
		t.Fatalf("old sample resolved as %#v", old)
	}
	current := registry.Resolve("node-a", 77, finished.Add(time.Second))
	if current.State != Resolved || current.Instance.Key.Generation != 2 {
		t.Fatalf("new sample resolved as %#v", current)
	}
}

func TestRegistryRejectsOverlappingLifetimeAndStaleRebind(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Hour)
	in := testInstance("node-a", 90, 1, start, "pod-a", "ctl-a")
	created, _, err := registry.Register(in)
	if err != nil {
		t.Fatal(err)
	}
	overlap := testInstance("node-a", 90, 2, start.Add(time.Minute), "pod-b", "ctl-b")
	if _, _, err := registry.Register(overlap); !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("expected overlap conflict, got %v", err)
	}
	next := created.Workload
	next.PodUID = "pod-c"
	if _, err := registry.Rebind(created.Key, next, created.Version+10, time.Now().UTC()); !errors.Is(err, ErrStaleVersion) {
		t.Fatalf("expected stale version, got %v", err)
	}
}

func TestMembersOverlappingSelectsByLifetime(t *testing.T) {
	registry := NewRegistry()
	base := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	finish := func(at time.Time) *time.Time { return &at }
	cases := []struct {
		cgroup uint64
		start  time.Time
		finish *time.Time
		in     bool
	}{
		{1, base, finish(base.Add(30 * time.Second)), true},      // scaled out mid-window
		{2, base.Add(30 * time.Second), nil, true},                // scaled in mid-window
		{3, base.Add(-time.Minute), finish(base), false},          // ends exactly at window start
		{4, base.Add(time.Minute), nil, false},                    // starts exactly at window end
		{5, base.Add(2 * time.Minute), nil, false},                // entirely after the window
		{6, base.Add(-time.Minute), finish(base.Add(-30 * time.Second)), false}, // entirely before
		{7, base.Add(-time.Minute), nil, true},                    // spans the whole window
	}
	for _, tc := range cases {
		in := testInstance("node-a", tc.cgroup, 1, tc.start, "pod-a", "ctl-a")
		in.FinishedAt = tc.finish
		if _, _, err := registry.Register(in); err != nil {
			t.Fatal(err)
		}
	}
	members := registry.MembersOverlapping("controller", "ctl-a", base, base.Add(time.Minute))
	got := make(map[uint64]bool)
	for _, member := range members {
		got[member.Key.CgroupID] = true
	}
	for _, tc := range cases {
		if got[tc.cgroup] != tc.in {
			t.Fatalf("cgroup %d membership=%v want %v", tc.cgroup, got[tc.cgroup], tc.in)
		}
	}
	if len(members) != 3 {
		t.Fatalf("got %d members, want 3", len(members))
	}
}

func TestRegistrySnapshotRoundTripPreservesMembership(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Minute)
	for i := uint64(1); i <= 3; i++ {
		in := testInstance("node-a", 100+i, 1, start, "pod-a", "ctl-a")
		if _, _, err := registry.Register(in); err != nil {
			t.Fatal(err)
		}
	}
	restored := NewRegistry()
	if err := restored.Restore(registry.Snapshot()); err != nil {
		t.Fatal(err)
	}
	members := restored.Members("controller", "ctl-a", time.Now().UTC())
	if len(members) != 3 {
		t.Fatalf("got %d members", len(members))
	}
}
