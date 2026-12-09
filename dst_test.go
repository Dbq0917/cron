package cron

import (
	"testing"
	"time"
)

func loadTestLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Skipf("time zone %s unavailable: %v", name, err)
	}
	return loc
}

func chainNext(t *testing.T, schedule Schedule, start time.Time, count int) []time.Time {
	t.Helper()
	result := make([]time.Time, 0, count)
	current := start
	for i := 0; i < count; i++ {
		current = schedule.Next(current)
		if current.IsZero() {
			t.Fatalf("Next returned zero after %d results", i)
		}
		result = append(result, current)
	}
	return result
}

func TestDST2026ReconciliationTransitions(t *testing.T) {
	ny := loadTestLocation(t, "America/New_York")

	t.Run("spring second Sunday runs same day", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 0 2 * * 0")
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2026, 3, 2, 0, 0, 0, 0, ny)
		got := schedule.Next(start)
		want := time.Date(2026, 3, 8, 3, 0, 0, 0, ny)
		if !got.Equal(want) {
			t.Fatalf("spring run = %s (%s), want %s (%s)", got.In(ny), got.UTC(), want.In(ny), want.UTC())
		}

		sequence := chainNext(t, schedule, time.Date(2026, 3, 1, 0, 0, 0, 0, ny), 4)
		var marchEight []time.Time
		for _, at := range sequence {
			local := at.In(ny)
			if local.Year() == 2026 && local.Month() == time.March && local.Day() == 8 {
				marchEight = append(marchEight, at)
			}
		}
		if len(marchEight) != 1 || !marchEight[0].Equal(want) {
			t.Fatalf("March 8 occurrences = %v, want exactly %v", marchEight, want)
		}
	})

	t.Run("fall first Sunday fixed time runs once", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 0 1 * * 0")
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2026, 10, 26, 0, 0, 0, 0, ny)
		sequence := chainNext(t, schedule, start, 3)
		want := []time.Time{
			time.Date(2026, 11, 1, 1, 0, 0, 0, ny),
			time.Date(2026, 11, 8, 1, 0, 0, 0, ny),
			time.Date(2026, 11, 15, 1, 0, 0, 0, ny),
		}
		for i := range want {
			if !sequence[i].Equal(want[i]) {
				t.Fatalf("sequence[%d] = %s (%s), want %s (%s); full=%v",
					i, sequence[i].In(ny), sequence[i].UTC(), want[i].In(ny), want[i].UTC(), sequence)
			}
		}
	})

	t.Run("fall daily fixed time skips repeated copy", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 30 1 * * *")
		if err != nil {
			t.Fatal(err)
		}
		sequence := chainNext(t, schedule, time.Date(2026, 10, 31, 12, 0, 0, 0, ny), 3)
		want := []time.Time{
			time.Date(2026, 11, 1, 1, 30, 0, 0, ny),
			time.Date(2026, 11, 2, 1, 30, 0, 0, ny),
			time.Date(2026, 11, 3, 1, 30, 0, 0, ny),
		}
		for i := range want {
			if !sequence[i].Equal(want[i]) {
				t.Fatalf("sequence[%d] = %s (%s), want %s (%s); full=%v",
					i, sequence[i].In(ny), sequence[i].UTC(), want[i].In(ny), want[i].UTC(), sequence)
			}
		}
	})

	t.Run("hourly rhythm keeps both fall copies", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 0 * * * *")
		if err != nil {
			t.Fatal(err)
		}
		sequence := chainNext(t, schedule, time.Date(2026, 11, 1, 0, 0, 0, 0, ny), 4)
		wantUTC := []string{
			"2026-11-01T05:00:00Z",
			"2026-11-01T06:00:00Z",
			"2026-11-01T07:00:00Z",
			"2026-11-01T08:00:00Z",
		}
		for i, want := range wantUTC {
			if got := sequence[i].UTC().Format(time.RFC3339); got != want {
				t.Fatalf("hourly[%d] = %s, want %s; sequence=%v", i, got, wantUTC[i], sequence)
			}
		}
	})
}

func TestDSTFallBackFixedSlotsRunOncePerWallSlot(t *testing.T) {
	ny := loadTestLocation(t, "America/New_York")
	tests := []struct {
		name string
		spec string
		want []time.Time
	}{
		{
			name: "comma minutes",
			spec: "TZ=America/New_York 0,30 1 * * *",
			want: []time.Time{
				time.Date(2026, 11, 1, 1, 0, 0, 0, ny),
				time.Date(2026, 11, 1, 1, 30, 0, 0, ny),
				time.Date(2026, 11, 2, 1, 0, 0, 0, ny),
			},
		},
		{
			name: "step minutes",
			spec: "TZ=America/New_York */20 1 * * *",
			want: []time.Time{
				time.Date(2026, 11, 1, 1, 0, 0, 0, ny),
				time.Date(2026, 11, 1, 1, 20, 0, 0, ny),
				time.Date(2026, 11, 1, 1, 40, 0, 0, ny),
				time.Date(2026, 11, 2, 1, 0, 0, 0, ny),
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			schedule, err := ParseStandard(tc.spec)
			if err != nil {
				t.Fatal(err)
			}
			sequence := chainNext(t, schedule, time.Date(2026, 10, 31, 12, 0, 0, 0, ny), len(tc.want))
			for i := range tc.want {
				if !sequence[i].Equal(tc.want[i]) {
					t.Fatalf("sequence[%d] = %s (%s), want %s (%s); full=%v",
						i, sequence[i].In(ny), sequence[i].UTC(), tc.want[i].In(ny), tc.want[i].UTC(), sequence)
				}
			}
			wallDays := map[string]int{}
			for _, at := range sequence {
				local := at.In(ny)
				key := local.Format("2006-01-02 15:04")
				wallDays[key]++
				if wallDays[key] > 1 {
					t.Fatalf("same wall-clock slot repeated: %s in %v", key, sequence)
				}
			}
		})
	}
}

func TestDSTOddOffsetTransitions(t *testing.T) {
	lordHowe := loadTestLocation(t, "Australia/Lord_Howe")
	chatham := loadTestLocation(t, "Pacific/Chatham")

	t.Run("Lord Howe 30 minute spring gap", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=Australia/Lord_Howe 15 2 * * *")
		if err != nil {
			t.Fatal(err)
		}
		got := schedule.Next(time.Date(2026, 10, 3, 2, 15, 0, 0, lordHowe))
		want := time.Date(2026, 10, 4, 2, 45, 0, 0, lordHowe)
		if !got.Equal(want) {
			t.Fatalf("got %s (%s), want %s (%s)", got.In(lordHowe), got.UTC(), want.In(lordHowe), want.UTC())
		}
	})

	t.Run("Chatham fall chain does not stick", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=Pacific/Chatham 45 3 * * *")
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2016, 4, 1, 14, 0, 0, 0, time.UTC)
		sequence := chainNext(t, schedule, start, 5)
		for i, at := range sequence {
			if i > 0 && !at.After(sequence[i-1]) {
				t.Fatalf("sequence not strictly increasing at %d: %v", i, sequence)
			}
			t.Logf("Chatham[%d] = %s UTC=%s", i, at.In(chatham).Format("2006-01-02 15:04:05 -07:00"), at.UTC())
		}
		wantFirst := time.Date(2016, 4, 3, 3, 45, 0, 0, chatham)
		if !sequence[0].Equal(wantFirst) {
			t.Fatalf("first = %s (%s), want %s (%s)", sequence[0].In(chatham), sequence[0].UTC(), wantFirst.In(chatham), wantFirst.UTC())
		}
	})
}

func TestDSTCronWakeRecurrence(t *testing.T) {
	ny := loadTestLocation(t, "America/New_York")

	t.Run("weekly reconciliation with timer wake latency", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 0 2 * * 0")
		if err != nil {
			t.Fatal(err)
		}
		query := time.Date(2026, 3, 2, 0, 0, 0, 0, ny)
		var runs []time.Time
		for i := 0; i < 4; i++ {
			scheduled := schedule.Next(query)
			runs = append(runs, scheduled)
			query = scheduled.Add(25 * time.Millisecond)
		}
		want := []time.Time{
			time.Date(2026, 3, 8, 3, 0, 0, 0, ny),
			time.Date(2026, 3, 15, 2, 0, 0, 0, ny),
			time.Date(2026, 3, 22, 2, 0, 0, 0, ny),
			time.Date(2026, 3, 29, 2, 0, 0, 0, ny),
		}
		for i := range want {
			if !runs[i].Equal(want[i]) {
				t.Fatalf("run[%d] = %s (%s), want %s (%s); runs=%v",
					i, runs[i].In(ny), runs[i].UTC(), want[i].In(ny), want[i].UTC(), runs)
			}
		}
	})

	t.Run("fall billing job with timer wake latency", func(t *testing.T) {
		schedule, err := ParseStandard("TZ=America/New_York 0 1 * * 0")
		if err != nil {
			t.Fatal(err)
		}
		query := time.Date(2026, 10, 26, 0, 0, 0, 0, ny)
		var runs []time.Time
		for i := 0; i < 3; i++ {
			scheduled := schedule.Next(query)
			runs = append(runs, scheduled)
			query = scheduled.Add(25 * time.Millisecond)
		}
		want := []time.Time{
			time.Date(2026, 11, 1, 1, 0, 0, 0, ny),
			time.Date(2026, 11, 8, 1, 0, 0, 0, ny),
			time.Date(2026, 11, 15, 1, 0, 0, 0, ny),
		}
		for i := range want {
			if !runs[i].Equal(want[i]) {
				t.Fatalf("run[%d] = %s (%s), want %s (%s); runs=%v",
					i, runs[i].In(ny), runs[i].UTC(), want[i].In(ny), want[i].UTC(), runs)
			}
		}
	})
}

func TestNextThroughput200000(t *testing.T) {
	specs := []string{
		"*/5 * * * *",
		"15,45 9-17 * * 1-5",
		"0 2 * * 0",
		"TZ=America/New_York 0 1 * * 0",
		"*/15 * * * *",
	}
	schedules := make([]Schedule, 0, len(specs))
	for _, spec := range specs {
		schedule, err := ParseStandard(spec)
		if err != nil {
			t.Fatal(err)
		}
		schedules = append(schedules, schedule)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := time.Now()
	var sink time.Time
	for i := 0; i < 200000; i++ {
		schedule := schedules[i%len(schedules)]
		sink = schedule.Next(base.Add(time.Duration(i%100000) * time.Second))
	}
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("200000 Next calls took %v; budget is 2s", elapsed)
	}
	t.Logf("200000 mixed Next calls: %v (%.0f ns/call), sink=%v", elapsed, float64(elapsed.Nanoseconds())/200000, sink)
}

func BenchmarkNextDSTSafeCommon(b *testing.B) {
	schedule, err := ParseStandard("*/5 * * * *")
	if err != nil {
		b.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = schedule.Next(now)
	}
}

func BenchmarkNextDSTSafeZone(b *testing.B) {
	schedule, err := ParseStandard("TZ=America/New_York 0 9 * * 1-5")
	if err != nil {
		b.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = schedule.Next(now)
	}
}
