package matchmaking

import (
	"fmt"
	"time"
)

// TickArrival contains players that enter the queue before one simulated tick.
type TickArrival struct {
	Tick    int
	Players []Player
}

// SimulationSpec is a deterministic time-stepped matchmaking scenario.
type SimulationSpec struct {
	Start    time.Time
	Step     time.Duration
	Ticks    int
	Arrivals []TickArrival
	Config   Config
}

// SimulationResult contains every tick conclusion and the final bias report.
type SimulationResult struct {
	Spec      SimulationSpec
	Ticks     []Result
	Matches   []Match
	Records   []WaitRecord
	Remaining []Player
	Report    BiasReport
}

// RunSimulation adds arrivals at their declared ticks, runs MatchAt for every
// tick, and diagnoses the resulting cross-segment wait deviation.
func RunSimulation(spec SimulationSpec) (*SimulationResult, error) {
	if spec.Ticks <= 0 {
		return nil, fmt.Errorf("%w: simulation ticks must be positive", ErrInvalidConfig)
	}
	if spec.Step <= 0 {
		return nil, fmt.Errorf("%w: simulation step must be positive", ErrInvalidConfig)
	}

	matcher, err := New(spec.Config)
	if err != nil {
		return nil, err
	}

	arrivalsByTick := make(map[int][]Player)
	for _, arrival := range spec.Arrivals {
		if arrival.Tick < 0 || arrival.Tick >= spec.Ticks {
			return nil, fmt.Errorf("%w: arrival tick %d outside [0,%d)", ErrInvalidConfig, arrival.Tick, spec.Ticks)
		}
		arrivalsByTick[arrival.Tick] = append(arrivalsByTick[arrival.Tick], arrival.Players...)
	}

	tickResults := make([]Result, 0, spec.Ticks)
	allMatches := make([]Match, 0)
	lastNow := spec.Start

	for tick := 0; tick < spec.Ticks; tick++ {
		now := spec.Start.Add(time.Duration(tick) * spec.Step)
		lastNow = now

		for _, player := range arrivalsByTick[tick] {
			if player.JoinedAt.IsZero() {
				player.JoinedAt = now
			}
			if err := matcher.Add(player); err != nil {
				return nil, fmt.Errorf("add player %q at tick %d: %w", player.ID, tick, err)
			}
		}

		result, err := matcher.MatchAt(now)
		if err != nil {
			return nil, fmt.Errorf("match tick %d: %w", tick, err)
		}
		tickResults = append(tickResults, *result)
		allMatches = append(allMatches, result.Matches...)
	}

	records := RecordsFromMatches(allMatches)
	remaining := matcher.Queue()
	report := DiagnoseRun(DiagnosisInput{
		Records:     records,
		Thresholds:  spec.Config.Equity,
		Ticks:       tickResults,
		Remaining:   remaining,
		EvaluatedAt: lastNow,
	})

	return &SimulationResult{
		Spec:      spec,
		Ticks:     tickResults,
		Matches:   allMatches,
		Records:   records,
		Remaining: remaining,
		Report:    report,
	}, nil
}
