package aggregate

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

type Engine struct {
	mu         sync.RWMutex
	registry   *identity.Registry
	version    uint64
	intervals  map[identity.InstanceKey][]delta.Interval
	byID       map[string]delta.Interval
	rejections map[identity.InstanceKey][]Rejection
	now        func() time.Time
}

// Rejection is one sample the delta engine refused to turn into an interval,
// kept so queries can list window-local rejected evidence per member.
type Rejection struct {
	At          time.Time
	Reason      string
	Detail      string
	Uncertainty time.Duration
}

func NewEngine(registry *identity.Registry) *Engine {
	return &Engine{
		registry:   registry,
		intervals:  make(map[identity.InstanceKey][]delta.Interval),
		byID:       make(map[string]delta.Interval),
		rejections: make(map[identity.InstanceKey][]Rejection),
		now:        func() time.Time { return time.Now().UTC() },
	}
}

func (e *Engine) Add(interval delta.Interval) (bool, error) {
	if err := interval.Validate(); err != nil {
		return false, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if prior, ok := e.byID[interval.ID]; ok {
		if prior.Start.Equal(interval.Start) && prior.End.Equal(interval.End) && prior.CPUDeltaNanos == interval.CPUDeltaNanos {
			return false, nil
		}
		return false, fmt.Errorf("interval id %s conflicts with existing value", interval.ID)
	}
	e.byID[interval.ID] = interval
	list := append(e.intervals[interval.Instance], interval)
	sort.SliceStable(list, func(i, j int) bool {
		if list[i].Start.Equal(list[j].Start) {
			return list[i].End.Before(list[j].End)
		}
		return list[i].Start.Before(list[j].Start)
	})
	e.intervals[interval.Instance] = list
	e.version++
	return true, nil
}

func (e *Engine) NoteRejected(key identity.InstanceKey, at time.Time, reason, detail string, uncertainty time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rejections[key] = append(e.rejections[key], Rejection{At: at, Reason: reason, Detail: detail, Uncertainty: uncertainty})
}

func (e *Engine) Query(query Query) (Result, error) {
	if err := query.Validate(); err != nil {
		return Result{}, err
	}
	// Select members by lifetime overlap with the window so that instances
	// scaled in or out inside the window still contribute their expected
	// share instead of silently vanishing from the average.
	members := e.registry.MembersOverlapping(string(query.Kind), query.UID, query.Start, query.End)
	result := Result{
		Kind: query.Kind, UID: query.UID, Start: query.Start, End: query.End,
		ExpectedMembers: len(members), IdentityVersion: e.registry.Version(), CalculatedAt: e.now(),
	}
	if len(members) == 0 {
		result.Status = StatusNoMembers
		result.Reasons = []string{"no registered members for stable uid"}
		return result, nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	result.AggregationVer = e.version
	for _, member := range members {
		memberStart, memberEnd, ok := lifetimeBounds(query.Start, query.End, member.StartedAt, member.FinishedAt)
		if !ok {
			continue
		}
		expected := memberEnd.Sub(memberStart)
		all := intervalsOverlapping(e.intervals[member.Key], query.Start, query.End)
		// Coverage and gaps are measured only against the member's own
		// lifetime inside the window; unionDuration merges overlapping
		// intervals so duplicated evidence cannot inflate coverage.
		covered, gaps := unionDuration(all, memberStart, memberEnd)
		if covered > expected {
			covered = expected
		}
		evidence := MemberEvidence{
			Instance: member.Key, ContainerName: member.Workload.ContainerName,
			Covered: covered, Expected: expected, Intervals: len(all), Gaps: gaps,
		}
		evidence.Coverage = float64(covered) / float64(expected)
		for _, interval := range all {
			if interval.Reliability != delta.Reliable {
				clipped, ok := delta.Clip(interval, query.Start, query.End)
				if !ok {
					clipped = interval
				}
				evidence.Rejected = append(evidence.Rejected, RejectedInterval{
					ID: interval.ID, Start: clipped.Start, End: clipped.End,
					Reason: string(interval.Reliability), Detail: interval.Reason, Uncertainty: interval.Uncertainty,
				})
				continue
			}
			clipped, ok := delta.Clip(interval, query.Start, query.End)
			if !ok {
				continue
			}
			evidence.CPUUsageNanos += clipped.CPUDeltaNanos
			evidence.MemoryLastBytes = clipped.MemoryEndBytes
			if clipped.MemoryPeakBytes > evidence.MemoryPeakBytes {
				evidence.MemoryPeakBytes = clipped.MemoryPeakBytes
			}
			if clipped.Uncertainty > evidence.Uncertainty {
				evidence.Uncertainty = clipped.Uncertainty
			}
			if evidence.First.IsZero() || clipped.Start.Before(evidence.First) {
				evidence.First = clipped.Start
			}
			if clipped.End.After(evidence.Last) {
				evidence.Last = clipped.End
			}
			result.OOMEvents += interval.OOMDelta
		}
		for _, rejection := range e.rejections[member.Key] {
			if rejection.At.Before(query.Start) || !rejection.At.Before(query.End) {
				continue
			}
			evidence.Rejected = append(evidence.Rejected, RejectedInterval{
				Start: rejection.At, End: rejection.At,
				Reason: rejection.Reason, Detail: rejection.Detail, Uncertainty: rejection.Uncertainty,
			})
		}
		sort.Slice(evidence.Rejected, func(i, j int) bool {
			if evidence.Rejected[i].Start.Equal(evidence.Rejected[j].Start) {
				return evidence.Rejected[i].ID < evidence.Rejected[j].ID
			}
			return evidence.Rejected[i].Start.Before(evidence.Rejected[j].Start)
		})
		evidence.RejectedIntervals = len(evidence.Rejected)
		if evidence.Intervals > 0 {
			result.ObservedMembers++
		}
		result.CPUUsageNanos += evidence.CPUUsageNanos
		result.MemoryLastBytes += evidence.MemoryLastBytes
		result.MemoryPeakBytes += evidence.MemoryPeakBytes
		result.Covered += evidence.Covered
		result.Expected += evidence.Expected
		if evidence.Uncertainty > result.MaxUncertainty {
			result.MaxUncertainty = evidence.Uncertainty
		}
		result.Members = append(result.Members, evidence)
	}
	if result.Expected > 0 {
		result.Coverage = float64(result.Covered) / float64(result.Expected)
		result.AverageCPUCores = float64(result.CPUUsageNanos) / float64(result.Expected.Nanoseconds())
	}
	minCoverage := query.MinCoverage
	if minCoverage == 0 {
		minCoverage = 0.8
	}
	switch {
	case result.Coverage >= 0.999999:
		result.Status = StatusComplete
	case result.Coverage >= minCoverage:
		result.Status = StatusPartial
		result.Reasons = append(result.Reasons, "coverage contains one or more gaps")
	default:
		result.Status = StatusInsufficient
		result.Reasons = append(result.Reasons, fmt.Sprintf("coverage %.4f is below required %.4f", result.Coverage, minCoverage))
	}
	if result.Status == StatusInsufficient {
		// Below the threshold the totals are not a reliable metric: withhold
		// the numbers and keep only coverage and per-member evidence.
		result.CPUUsageNanos = 0
		result.AverageCPUCores = 0
		result.MemoryLastBytes = 0
		result.MemoryPeakBytes = 0
		result.OOMEvents = 0
		result.Reasons = append(result.Reasons, "aggregate values withheld until coverage reaches the required threshold")
	}
	for _, member := range result.Members {
		if member.Intervals == 0 {
			result.Reasons = append(result.Reasons, "member "+member.Instance.String()+" has no interval")
		}
		if member.RejectedIntervals > 0 {
			result.Reasons = append(result.Reasons, fmt.Sprintf("member %s has %d rejected intervals", member.Instance, member.RejectedIntervals))
		}
	}
	result.Reasons = uniqueReasons(result.Reasons)
	sort.Slice(result.Members, func(i, j int) bool { return result.Members[i].Instance.String() < result.Members[j].Instance.String() })
	return result, nil
}

func intervalsOverlapping(list []delta.Interval, start, end time.Time) []delta.Interval {
	idx := sort.Search(len(list), func(i int) bool { return list[i].End.After(start) })
	var result []delta.Interval
	for ; idx < len(list); idx++ {
		if !list[idx].Start.Before(end) {
			break
		}
		result = append(result, list[idx])
	}
	return result
}

func (e *Engine) Snapshot() Snapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := Snapshot{Version: e.version}
	for _, list := range e.intervals {
		result.Intervals = append(result.Intervals, list...)
	}
	sort.Slice(result.Intervals, func(i, j int) bool { return result.Intervals[i].ID < result.Intervals[j].ID })
	return result
}

func (e *Engine) Restore(snapshot Snapshot) error {
	for _, interval := range snapshot.Intervals {
		if _, err := e.Add(interval); err != nil {
			return err
		}
	}
	e.mu.Lock()
	if snapshot.Version > e.version {
		e.version = snapshot.Version
	}
	e.mu.Unlock()
	return nil
}
