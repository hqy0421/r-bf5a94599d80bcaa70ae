package aggregate

import (
	"testing"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

func TestCoverageAccountsForMissingControllerMember(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Now().UTC().Add(-time.Minute)
	for i := uint64(1); i <= 2; i++ {
		_, _, err := registry.Register(identity.Instance{
			Key: identity.InstanceKey{Node: "n", CgroupID: i, Generation: 1}, Name: "app", StartedAt: base,
			Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-" + string(rune('0'+i)), ControllerUID: "ctl", ContainerName: "app"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	engine := NewEngine(registry)
	interval := delta.Interval{
		ID: "i1", Instance: identity.InstanceKey{Node: "n", CgroupID: 1, Generation: 1},
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-1", ControllerUID: "ctl", ContainerName: "app"},
		Start:    base, End: base.Add(time.Minute), StartSequence: 1, EndSequence: 2,
		CPUDeltaNanos: uint64((500 * time.Millisecond).Nanoseconds()), WallNanos: time.Minute.Nanoseconds(), CPUCores: 0.5,
		MemoryEndBytes: 100, MemoryPeakBytes: 120, Reliability: delta.Reliable,
	}
	if _, err := engine.Add(interval); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: base.Add(time.Minute), MinCoverage: 0.8})
	if err != nil {
		t.Fatal(err)
	}
	if result.Coverage != 0.5 || result.Status != StatusInsufficient || result.ExpectedMembers != 2 {
		t.Fatalf("unexpected result %#v", result)
	}
}

func lifecycleMember(t *testing.T, registry *identity.Registry, cgroup uint64, start time.Time, finish *time.Time) identity.InstanceKey {
	t.Helper()
	key := identity.InstanceKey{Node: "n", CgroupID: cgroup, Generation: 1}
	_, _, err := registry.Register(identity.Instance{
		Key: key, Name: "app", StartedAt: start, FinishedAt: finish,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-" + string(rune('0'+cgroup)), ControllerUID: "ctl", ContainerName: "app"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func reliableInterval(t *testing.T, engine *Engine, id string, key identity.InstanceKey, start, end time.Time) {
	t.Helper()
	wall := end.Sub(start)
	_, err := engine.Add(delta.Interval{
		ID: id, Instance: key,
		Workload:      identity.WorkloadRef{Namespace: "prod", PodUID: "pod", ControllerUID: "ctl", ContainerName: "app"},
		Start:         start, End: end, StartSequence: 1, EndSequence: 2,
		CPUDeltaNanos: uint64(wall.Nanoseconds() / 2), WallNanos: wall.Nanoseconds(), CPUCores: 0.5,
		MemoryEndBytes: 100, MemoryPeakBytes: 120, Reliability: delta.Reliable, Uncertainty: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func memberEvidence(t *testing.T, result Result, key identity.InstanceKey) MemberEvidence {
	t.Helper()
	for _, member := range result.Members {
		if member.Instance == key {
			return member
		}
	}
	t.Fatalf("member %s missing from result %#v", key, result.Members)
	return MemberEvidence{}
}

func TestQueryCountsScaledOutMemberForItsLifetime(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	end := base.Add(time.Minute)
	mid := base.Add(30 * time.Second)
	keyA := lifecycleMember(t, registry, 1, base, nil)
	keyB := lifecycleMember(t, registry, 2, base, &mid)
	engine := NewEngine(registry)
	reliableInterval(t, engine, "a1", keyA, base, end)
	reliableInterval(t, engine, "b1", keyB, base, base.Add(15*time.Second))
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: end, MinCoverage: 0.8})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExpectedMembers != 2 || result.Expected != 90*time.Second || result.Covered != 75*time.Second {
		t.Fatalf("scaled-out member not accounted: %#v", result)
	}
	if result.Status != StatusPartial {
		t.Fatalf("expected partial at coverage %.4f, got %s", result.Coverage, result.Status)
	}
	if result.CPUUsageNanos == 0 {
		t.Fatal("partial result must keep aggregate values")
	}
	evidenceB := memberEvidence(t, result, keyB)
	if evidenceB.Expected != 30*time.Second || evidenceB.Covered != 15*time.Second {
		t.Fatalf("member B evidence %#v", evidenceB)
	}
	if len(evidenceB.Gaps) != 1 || !evidenceB.Gaps[0].Start.Equal(base.Add(15*time.Second)) || !evidenceB.Gaps[0].End.Equal(mid) {
		t.Fatalf("member B gap must end at its lifetime end, got %#v", evidenceB.Gaps)
	}
}

func TestQueryScaledInMemberHasNoGapBeforeBirth(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	end := base.Add(time.Minute)
	mid := base.Add(30 * time.Second)
	keyA := lifecycleMember(t, registry, 1, base, nil)
	keyB := lifecycleMember(t, registry, 2, mid, nil)
	engine := NewEngine(registry)
	reliableInterval(t, engine, "a1", keyA, base, end)
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: end, MinCoverage: 0.8})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExpectedMembers != 2 || result.Expected != 90*time.Second {
		t.Fatalf("scaled-in member not accounted: %#v", result)
	}
	evidenceB := memberEvidence(t, result, keyB)
	if evidenceB.Expected != 30*time.Second {
		t.Fatalf("member B expected only its lifetime, got %#v", evidenceB)
	}
	if len(evidenceB.Gaps) != 1 || !evidenceB.Gaps[0].Start.Equal(mid) || !evidenceB.Gaps[0].End.Equal(end) {
		t.Fatalf("member B gap must start at its birth, got %#v", evidenceB.Gaps)
	}
	if result.Status != StatusInsufficient {
		t.Fatalf("expected insufficient at coverage %.4f, got %s", result.Coverage, result.Status)
	}
	if result.CPUUsageNanos != 0 || result.AverageCPUCores != 0 || result.MemoryLastBytes != 0 || result.MemoryPeakBytes != 0 || result.OOMEvents != 0 {
		t.Fatalf("insufficient result must withhold aggregate values: %#v", result)
	}
	evidenceA := memberEvidence(t, result, keyA)
	if evidenceA.CPUUsageNanos == 0 {
		t.Fatal("per-member evidence must survive withheld aggregates")
	}
}

func TestQueryOverlappingIntervalsDoNotDoubleCover(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	end := base.Add(time.Minute)
	keyA := lifecycleMember(t, registry, 1, base, nil)
	engine := NewEngine(registry)
	reliableInterval(t, engine, "a1", keyA, base, end)
	reliableInterval(t, engine, "a2", keyA, base.Add(10*time.Second), base.Add(50*time.Second))
	reliableInterval(t, engine, "a3", keyA, base.Add(20*time.Second), end)
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: end, MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Covered != time.Minute || result.Coverage != 1 || result.Status != StatusComplete {
		t.Fatalf("overlapping intervals inflated coverage: %#v", result)
	}
	if len(result.Members) != 1 || len(result.Members[0].Gaps) != 0 {
		t.Fatalf("unexpected gaps: %#v", result.Members)
	}
}

func TestQueryInsufficientListsGapsUncertaintyAndRejections(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	end := base.Add(time.Minute)
	keyA := lifecycleMember(t, registry, 1, base, nil)
	engine := NewEngine(registry)
	reliableInterval(t, engine, "a1", keyA, base, base.Add(30*time.Second))
	bad := delta.Interval{
		ID: "a2", Instance: keyA,
		Workload:      identity.WorkloadRef{Namespace: "prod", PodUID: "pod", ControllerUID: "ctl", ContainerName: "app"},
		Start:         base.Add(30 * time.Second), End: base.Add(45 * time.Second), StartSequence: 2, EndSequence: 3,
		CPUDeltaNanos: uint64((5 * time.Second).Nanoseconds()), WallNanos: (15 * time.Second).Nanoseconds(), CPUCores: 0.34,
		Reliability: delta.ClockUncertain, Reason: "combined clock uncertainty consumes interval",
		Uncertainty: 300 * time.Millisecond,
	}
	if _, err := engine.Add(bad); err != nil {
		t.Fatal(err)
	}
	engine.NoteRejected(keyA, base.Add(50*time.Second), string(delta.SequenceGap), "sequence jumped from 3 to 5", 2*time.Millisecond)
	engine.NoteRejected(keyA, base.Add(-time.Minute), string(delta.CounterReset), "outside the window", 0)
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: end, MinCoverage: 0.8})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusInsufficient {
		t.Fatalf("expected insufficient, got %s", result.Status)
	}
	if result.CPUUsageNanos != 0 || result.AverageCPUCores != 0 {
		t.Fatalf("numbers must be rejected below threshold: %#v", result)
	}
	evidence := memberEvidence(t, result, keyA)
	if evidence.CPUUsageNanos == 0 {
		t.Fatalf("member evidence lost: %#v", evidence)
	}
	if evidence.Uncertainty != time.Millisecond || result.MaxUncertainty != time.Millisecond {
		t.Fatalf("clock uncertainty must come from reliable intervals only: %#v", evidence)
	}
	if len(evidence.Gaps) != 1 || !evidence.Gaps[0].Start.Equal(base.Add(30*time.Second)) || !evidence.Gaps[0].End.Equal(end) {
		t.Fatalf("gaps %#v", evidence.Gaps)
	}
	if evidence.RejectedIntervals != 2 || len(evidence.Rejected) != 2 {
		t.Fatalf("rejected evidence %#v", evidence.Rejected)
	}
	stored := evidence.Rejected[0]
	if stored.ID != "a2" || stored.Reason != string(delta.ClockUncertain) || stored.Uncertainty != 300*time.Millisecond {
		t.Fatalf("stored rejection %#v", stored)
	}
	if !stored.Start.Equal(base.Add(30*time.Second)) || !stored.End.Equal(base.Add(45*time.Second)) {
		t.Fatalf("stored rejection span %#v", stored)
	}
	refused := evidence.Rejected[1]
	if refused.ID != "" || refused.Reason != string(delta.SequenceGap) || !refused.Start.Equal(base.Add(50*time.Second)) || !refused.End.Equal(base.Add(50*time.Second)) {
		t.Fatalf("sample rejection %#v", refused)
	}
	for _, rejected := range evidence.Rejected {
		if rejected.Start.Before(base) {
			t.Fatalf("rejection outside window leaked: %#v", rejected)
		}
	}
}
