package aggregate

import (
	"strings"
	"testing"
	"time"
)

func TestOpenMetricsWithholdsValuesWhenInsufficient(t *testing.T) {
	result := Result{
		Kind: QueryController, UID: "ctl", Status: StatusInsufficient,
		Start: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC),
		Coverage: 0.4, Covered: 24 * time.Second, Expected: time.Minute,
		ExpectedMembers: 2, ObservedMembers: 1, MaxUncertainty: time.Millisecond,
		CalculatedAt: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC),
		Reasons:      []string{"coverage 0.4000 is below required 0.8000"},
	}
	var builder strings.Builder
	if err := WriteOpenMetrics(&builder, result, ExportOptions{Prefix: "metricferry"}); err != nil {
		t.Fatal(err)
	}
	output := builder.String()
	for _, withheld := range []string{"cpu_usage_seconds", "cpu_average_cores", "memory_last_bytes", "memory_peak_bytes", "oom_events_total"} {
		if strings.Contains(output, withheld) {
			t.Fatalf("insufficient result exported %s:\n%s", withheld, output)
		}
	}
	for _, evidence := range []string{"coverage_ratio", "expected_members", "observed_members", "max_clock_uncertainty_seconds"} {
		if !strings.Contains(output, evidence) {
			t.Fatalf("insufficient result lost evidence %s:\n%s", evidence, output)
		}
	}
}

func TestOpenMetricsExportsValuesWhenPartial(t *testing.T) {
	result := Result{
		Kind: QueryController, UID: "ctl", Status: StatusPartial,
		Start: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC),
		CPUUsageNanos: uint64((30 * time.Second).Nanoseconds()), AverageCPUCores: 0.5,
		Coverage: 0.9, Covered: 54 * time.Second, Expected: time.Minute,
		ExpectedMembers: 1, ObservedMembers: 1,
		CalculatedAt: time.Date(2026, 11, 30, 0, 1, 0, 0, time.UTC),
	}
	var builder strings.Builder
	if err := WriteOpenMetrics(&builder, result, ExportOptions{Prefix: "metricferry"}); err != nil {
		t.Fatal(err)
	}
	output := builder.String()
	if !strings.Contains(output, "cpu_usage_seconds") || !strings.Contains(output, "cpu_average_cores") {
		t.Fatalf("partial result must export values:\n%s", output)
	}
}
