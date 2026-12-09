package cron

import "time"

// Next returns the next activation time for the schedule.
//
// The bit-field search in nextLegacy keeps the historical interpretation of
// ordinary expressions. This wrapper adds the two transition-day guarantees
// required by long-running reconciliation jobs:
//
//   - A wall-clock slot skipped by a forward offset change is still represented
//     once on the transition day, shifted to the first real instant after the
//     skipped interval.
//   - A fixed wall-clock slot repeated by a backward offset change is not
//     enumerated twice in one recurrence chain. Rhythms that also match one
//     repeat length away (for example every minute or every hour) keep their
//     elapsed-time cadence through both copies.
func (s *SpecSchedule) Next(t time.Time) time.Time {
	legacy := s.nextLegacy(t)
	if legacy.IsZero() {
		return time.Time{}
	}

	loc, originalLocation := s.locations(t)
	query := t.In(loc)
	candidate := legacy.In(loc)

	if !dstResolutionNeeded(query, candidate) {
		return legacy
	}

	if run, ok := s.nextGapRun(query, candidate, loc); ok {
		return run.In(originalLocation)
	}

	if !s.matchesWallClock(candidate) {
		if repaired, ok := s.repairInvalidDSTCandidate(query, candidate, loc); ok {
			return repaired.In(originalLocation)
		}
	}

	resolved, changed := s.skipFallBackRepeat(query, candidate, loc)
	if changed {
		return resolved.In(originalLocation)
	}
	return legacy
}

// dstResolutionNeeded is the hot-path gate. Ordinary next-time searches stay
// inside one zone period and pay only for the bounds lookup; the full
// transition scan runs only when the candidate crosses a period boundary or
// the query is inside the first hours after a zone change.
func dstResolutionNeeded(query, candidate time.Time) bool {
	start, end := query.ZoneBounds()
	if end.IsZero() {
		return false
	}
	if !candidate.Before(end) {
		return true
	}
	return !start.IsZero() && query.Before(start.Add(3*time.Hour))
}

func (s *SpecSchedule) locations(t time.Time) (loc, originalLocation *time.Location) {
	originalLocation = t.Location()
	loc = s.Location
	if loc == time.Local {
		loc = originalLocation
	}
	return loc, originalLocation
}

// nextGapRun returns the catch-up run for the first forward transition whose
// skipped schedule slot falls before the ordinary next match. The search is
// bounded by the legacy result so ordinary calls do not scan the timeline.
func (s *SpecSchedule) nextGapRun(after, limit time.Time, loc *time.Location) (time.Time, bool) {
	transition, _ := after.ZoneBounds()
	if transition.IsZero() || transition.After(after) ||
		!after.Before(transition.Add(offsetChange(transition, loc))) {
		transition = zoneEndAfter(after)
	}

	for !transition.IsZero() && transition.Before(limit) {
		if run, ok := s.gapRun(transition, loc); ok && run.After(after) && run.Before(limit) {
			return run, true
		}
		transition = zoneEndAfter(transition)
	}
	return time.Time{}, false
}

func zoneEndAfter(t time.Time) time.Time {
	probe := t
	for i := 0; i < 48; i++ {
		_, end := probe.ZoneBounds()
		if end.IsZero() || end.After(t) {
			return end
		}
		probe = probe.Add(time.Hour)
	}
	return time.Time{}
}

func offsetChange(transition time.Time, loc *time.Location) time.Duration {
	_, beforeOffset := transition.Add(-time.Nanosecond).In(loc).Zone()
	_, afterOffset := transition.In(loc).Zone()
	return time.Duration(afterOffset-beforeOffset) * time.Second
}

// gapRun returns the single catch-up run for a forward transition. It uses
// the earliest selected wall time inside the skipped interval; later selected
// times in the same gap merge into that run.
func (s *SpecSchedule) gapRun(transition time.Time, loc *time.Location) (time.Time, bool) {
	_, beforeOffset := transition.Add(-time.Nanosecond).In(loc).Zone()
	gap := offsetChange(transition, loc)
	if gap <= 0 {
		return time.Time{}, false
	}

	wallStart := transition.UTC().Add(time.Duration(beforeOffset) * time.Second)
	wallEnd := wallStart.Add(gap)
	for wall := wallStart; wall.Before(wallEnd); wall = wall.Truncate(time.Minute).Add(time.Minute) {
		if !s.matchesWallMinute(wall) {
			continue
		}
		for second := wall; second.Minute() == wall.Minute() && second.Before(wallEnd); second = second.Add(time.Second) {
			if 1<<uint(second.Second())&s.Second != 0 {
				return transition.Add(second.Sub(wallStart)), true
			}
		}
	}
	return time.Time{}, false
}

func (s *SpecSchedule) matchesWallMinute(wall time.Time) bool {
	return 1<<uint(wall.Month())&s.Month != 0 &&
		dayMatches(s, wall) &&
		1<<uint(wall.Hour())&s.Hour != 0 &&
		1<<uint(wall.Minute())&s.Minute != 0
}

func (s *SpecSchedule) matchesWallClock(wall time.Time) bool {
	return s.matchesWallMinute(wall) && 1<<uint(wall.Second())&s.Second != 0
}

// repairInvalidDSTCandidate handles legacy search results that land on a zone
// transition and therefore do not show a matching wall clock (for example a
// 45-minute offset zone where the transition instant displays 02:45 while the
// schedule selects 03:45). The matching reading one repeat length away gives
// the valid occurrence after the repeated interval.
func (s *SpecSchedule) repairInvalidDSTCandidate(query, candidate time.Time, loc *time.Location) (time.Time, bool) {
	repeat := secondCopyRepeat(candidate, loc)
	if repeat == 0 {
		return time.Time{}, false
	}
	wall := time.Date(candidate.Year(), candidate.Month(), candidate.Day(),
		candidate.Hour(), candidate.Minute(), candidate.Second(), 0, time.UTC)

	var repaired time.Time
	for _, shift := range []time.Duration{repeat, -repeat} {
		matchingWall := wall.Add(shift)
		if !s.matchesWallClock(matchingWall) {
			continue
		}
		candidateRun := time.Date(
			matchingWall.Year(), matchingWall.Month(), matchingWall.Day(),
			matchingWall.Hour(), matchingWall.Minute(), matchingWall.Second(), 0, loc)
		if candidateRun.After(query) && (repaired.IsZero() || candidateRun.Before(repaired)) {
			repaired = candidateRun
		}
	}
	return repaired, !repaired.IsZero()
}

// secondCopyRepeat reports the length of the repeated wall interval when
// candidate is in the second copy of a backward offset change.
func secondCopyRepeat(candidate time.Time, loc *time.Location) time.Duration {
	candidate = candidate.In(loc)
	transition, _ := candidate.ZoneBounds()
	if transition.IsZero() {
		return 0
	}
	repeat := -offsetChange(transition, loc)
	if repeat <= 0 || !candidate.Before(transition.Add(repeat)) {
		return 0
	}
	return repeat
}

// rhythmAcrossRepeat reports whether the expression has another match one
// repeat length away in wall-clock coordinates. Such a schedule keeps its
// cadence through both copies rather than collapsing the repeated interval.
func (s *SpecSchedule) rhythmAcrossRepeat(candidate time.Time, repeat time.Duration) bool {
	wall := time.Date(candidate.Year(), candidate.Month(), candidate.Day(),
		candidate.Hour(), candidate.Minute(), candidate.Second(), 0, time.UTC)
	return s.matchesWallClock(wall.Add(-repeat)) || s.matchesWallClock(wall.Add(repeat))
}

// skipFallBackRepeat advances through repeated copies of fixed wall slots.
// The query is the time from which the recurrence is being computed, so a
// second copy whose first copy is already at or before query is a duplicate
// in a running recurrence chain.
func (s *SpecSchedule) skipFallBackRepeat(query, candidate time.Time, loc *time.Location) (time.Time, bool) {
	current := candidate
	for attempts := 0; attempts < 100000; attempts++ {
		repeat := secondCopyRepeat(current, loc)
		if repeat == 0 || s.rhythmAcrossRepeat(current, repeat) {
			return current, current != candidate
		}

		firstCopy := current.Add(-repeat)
		if firstCopy.After(query) {
			return firstCopy, true
		}

		next := s.nextLegacy(current)
		if next.IsZero() || !next.After(current) {
			return current, current != candidate
		}
		current = next.In(loc)
	}
	return current, true
}
