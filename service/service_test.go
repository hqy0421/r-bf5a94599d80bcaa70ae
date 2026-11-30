package service

import (
	"errors"
	"testing"
	"time"

	"metricferry/aggregate"
	"metricferry/identity"
	"metricferry/sampler"
)

func setupService(t *testing.T) (*Service, time.Time) {
	t.Helper()
	svc, err := Open(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Close() })
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	if err := svc.AddClock(sampler.ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	_, err = svc.RegisterInstance(identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-1", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, base
}

func batch(base time.Time, id string, firstSeq uint64, cpus ...uint64) sampler.Batch {
	samples := make([]sampler.RawSample, len(cpus))
	for i, cpu := range cpus {
		seq := firstSeq + uint64(i)
		samples[i] = sampler.RawSample{Node: "node-a", CgroupID: 55, ObservedAt: base.Add(time.Duration(seq-1) * time.Second), ReceivedAt: base.Add(time.Duration(seq-1) * time.Second), CPUUsageNanos: cpu, MemoryBytes: 1024 + seq, WorkingSetBytes: 800, Sequence: seq, BatchID: id, ClockAnchorEpoch: 1}
	}
	return sampler.Batch{Node: "node-a", ID: id, FirstSeq: firstSeq, LastSeq: firstSeq + uint64(len(cpus)) - 1, Samples: samples, Final: true}
}

func TestServiceEndToEndCheckpointAndQuery(t *testing.T) {
	svc, base := setupService(t)
	report, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Intervals) != 3 || !report.Intervals[1].Accepted || !report.Intervals[2].Accepted {
		t.Fatalf("unexpected report %#v", report)
	}
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != aggregate.StatusComplete || result.CPUUsageNanos != uint64(2*time.Second) {
		t.Fatalf("unexpected query %#v", result)
	}
	manifest, err := svc.Checkpoint()
	if err != nil || manifest.Revision == 0 {
		t.Fatalf("manifest=%#v err=%v", manifest, err)
	}
}

func TestInjectedCrashLeavesReplayableLog(t *testing.T) {
	svc, base := setupService(t)
	svc.Faults.Arm(FaultAfterLogAppend, 2)
	_, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second)))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected error, got %v", err)
	}
	frames, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) < 4 {
		t.Fatalf("expected clock, identity and samples, got %d", len(frames))
	}
}

func TestQueryListsRejectedSampleEvidence(t *testing.T) {
	svc, base := setupService(t)
	// Sequence jumps from 2 to 4: the delta engine refuses the pair and the
	// aggregate engine must surface the rejection inside the query window.
	report, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Intervals) != 2 || !report.Intervals[1].Accepted {
		t.Fatalf("unexpected report %#v", report)
	}
	gapped, err := svc.Ingest(batch(base, "b2", 4, uint64(3*time.Second), uint64(4*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	if len(gapped.Intervals) != 2 || gapped.Intervals[0].Accepted || gapped.Intervals[0].Reason != "sequence_gap" {
		t.Fatalf("expected sequence gap rejection, got %#v", gapped.Intervals)
	}
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(4 * time.Second), MinCoverage: 0.9})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != aggregate.StatusInsufficient {
		t.Fatalf("expected insufficient coverage, got %#v", result)
	}
	if result.CPUUsageNanos != 0 || result.AverageCPUCores != 0 {
		t.Fatalf("numbers must be withheld below threshold: %#v", result)
	}
	if len(result.Members) != 1 {
		t.Fatalf("members %#v", result.Members)
	}
	member := result.Members[0]
	if member.RejectedIntervals != 1 || len(member.Rejected) != 1 {
		t.Fatalf("rejected evidence %#v", member)
	}
	rejected := member.Rejected[0]
	if rejected.Reason != "sequence_gap" || !rejected.Start.Equal(base.Add(3*time.Second)) {
		t.Fatalf("rejection detail %#v", rejected)
	}
	if len(member.Gaps) == 0 {
		t.Fatal("expected per-member gaps to explain the shortfall")
	}
}
