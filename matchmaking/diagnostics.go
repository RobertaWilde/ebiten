package matchmaking

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// SegmentWaitStats is the observed wait distribution for one rank segment.
type SegmentWaitStats struct {
	Tier       int           `json:"tier"`
	Count      int           `json:"count"`
	MinWait    time.Duration `json:"minWait"`
	MeanWait   time.Duration `json:"meanWait"`
	MedianWait time.Duration `json:"medianWait"`
	P95Wait    time.Duration `json:"p95Wait"`
	MaxWait    time.Duration `json:"maxWait"`
}

// RuleCause attributes a wait deviation to one auditable rule or input pattern.
type RuleCause struct {
	RuleID       RuleID             `json:"ruleId"`
	RuleName     string             `json:"ruleName"`
	Severity     string             `json:"severity"`
	Contribution float64            `json:"contribution"`
	Evidence     map[string]float64 `json:"evidence"`
	Explanation  string             `json:"explanation"`
}

// BiasReport is the top-level diagnosis conclusion for a run.
type BiasReport struct {
	GeneratedAt     time.Time          `json:"generatedAt"`
	WithinTolerance bool               `json:"withinTolerance"`
	Thresholds      EquityThresholds   `json:"thresholds"`
	Segments        []SegmentWaitStats `json:"segments"`
	MeanWaitGap     time.Duration      `json:"meanWaitGap"`
	MeanWaitRatio   float64            `json:"meanWaitRatio"`
	P95WaitGap      time.Duration      `json:"p95WaitGap"`
	P95WaitRatio    float64            `json:"p95WaitRatio"`
	PrimaryCause    *RuleCause         `json:"primaryCause,omitempty"`
	Causes          []RuleCause        `json:"causes"`
	Conclusion      string             `json:"conclusion"`
}

// WaitRecord is one matched player's wait and the rule trace of its match.
type WaitRecord struct {
	Player        Player
	MatchedAt     time.Time
	Wait          time.Duration
	Policy        Policy
	MatchSequence int
	DecisiveRule  RuleID
	Rules         []RuleStep
}

// DiagnosisInput supplies run-level capacity and queue state to DiagnoseRun.
type DiagnosisInput struct {
	Records     []WaitRecord
	Thresholds  EquityThresholds
	Ticks       []Result
	Remaining   []Player
	EvaluatedAt time.Time
}

var ruleDisplayNames = map[RuleID]string{
	RuleQueueAdmission:    "队列准入",
	RuleSegmentEquity:     "分段公平轮转",
	RuleWaitAging:         "等待老化",
	RuleFIFOOrder:         "先入先出",
	RuleRankPriorityOrder: "高分优先排序",
	RuleRankCompatibility: "段位与评分兼容窗口",
	RuleMatchAssembly:     "匹配成组",
	RuleResourceBudget:    "资源预算上限",
	RuleArrivalPattern:    "到队时间分布",
	RuleNoBias:            "无主导偏差规则",
}

// RuleDisplayName returns the Chinese operator-facing name for a rule ID.
func RuleDisplayName(id RuleID) string {
	if name, ok := ruleDisplayNames[id]; ok {
		return name
	}
	return string(id)
}

// RecordsFromMatches expands match conclusions into one wait record per player.
func RecordsFromMatches(matches []Match) []WaitRecord {
	records := make([]WaitRecord, 0, len(matches)*2)
	for _, match := range matches {
		for _, player := range match.Players {
			wait, ok := match.WaitDurations[player.ID]
			if !ok {
				wait = waitFor(player, match.CreatedAt)
			}
			records = append(records, WaitRecord{
				Player:        player,
				MatchedAt:     match.CreatedAt,
				Wait:          wait,
				MatchSequence: match.Sequence,
				DecisiveRule:  match.DecisiveRule,
				Rules:         match.Rules,
			})
		}
	}
	return records
}

// DiagnoseBias compares segment wait distributions and attributes the gap to
// the decisive ordering rule or compatibility evidence in the match traces.
func DiagnoseBias(records []WaitRecord, thresholds EquityThresholds) BiasReport {
	thresholds = normalizeEquityThresholds(thresholds)
	report := BiasReport{
		GeneratedAt: time.Now(),
		Thresholds:  thresholds,
		Causes:      []RuleCause{},
	}

	if len(records) == 0 {
		report.WithinTolerance = true
		report.Conclusion = "没有已完成的匹配记录，无法评估分段等待偏差。"
		return report
	}

	waitsByTier := make(map[int][]time.Duration)
	tierSet := make(map[int]struct{})
	for _, record := range records {
		tier := record.Player.Tier
		tierSet[tier] = struct{}{}
		waitsByTier[tier] = append(waitsByTier[tier], record.Wait)
	}

	tiers := make([]int, 0, len(tierSet))
	for tier := range tierSet {
		tiers = append(tiers, tier)
	}
	sort.Ints(tiers)

	var minimumMean, maximumMean time.Duration
	var minimumP95, maximumP95 time.Duration
	for index, tier := range tiers {
		waits := waitsByTier[tier]
		stats := segmentWaitStats(tier, waits)
		report.Segments = append(report.Segments, stats)
		if index == 0 {
			minimumMean, maximumMean = stats.MeanWait, stats.MeanWait
			minimumP95, maximumP95 = stats.P95Wait, stats.P95Wait
		} else {
			minimumMean = minDuration(minimumMean, stats.MeanWait)
			maximumMean = maxDuration(maximumMean, stats.MeanWait)
			minimumP95 = minDuration(minimumP95, stats.P95Wait)
			maximumP95 = maxDuration(maximumP95, stats.P95Wait)
		}
	}

	report.MeanWaitGap = maximumMean - minimumMean
	report.P95WaitGap = maximumP95 - minimumP95
	report.MeanWaitRatio = durationRatio(maximumMean, minimumMean)
	report.P95WaitRatio = durationRatio(maximumP95, minimumP95)
	report.WithinTolerance = report.MeanWaitRatio <= thresholds.MaxMeanWaitRatio &&
		report.P95WaitRatio <= thresholds.MaxP95WaitRatio

	tierValues := make([]float64, 0, len(records))
	waitValues := make([]float64, 0, len(records))
	rankPriorityRecords := 0
	equityRecords := 0
	fifoRecords := 0
	for _, record := range records {
		tierValues = append(tierValues, float64(record.Player.Tier))
		waitValues = append(waitValues, record.Wait.Seconds())
		switch record.DecisiveRule {
		case RuleRankPriorityOrder:
			rankPriorityRecords++
		case RuleSegmentEquity:
			equityRecords++
		case RuleFIFOOrder:
			fifoRecords++
		}
	}

	tierWaitCorrelation := pearsonCorrelation(tierValues, waitValues)
	uniqueTraces := uniqueMatchTraces(records)
	var compatibilityChecks, compatibilityRejections float64
	for _, steps := range uniqueTraces {
		for _, step := range steps {
			if step.RuleID != RuleRankCompatibility {
				continue
			}
			compatibilityChecks += step.Evidence["compatibility_checks"]
			compatibilityRejections += step.Evidence["rejected_by_tier"] + step.Evidence["rejected_by_rating"]
		}
	}

	if len(tiers) >= 2 && !report.WithinTolerance {
		if rankPriorityRecords > 0 && tierWaitCorrelation < -0.15 {
			contribution := clamp(0.55+math.Abs(tierWaitCorrelation)*0.40, 0, 0.98)
			cause := RuleCause{
				RuleID:       RuleRankPriorityOrder,
				RuleName:     RuleDisplayName(RuleRankPriorityOrder),
				Severity:     "root_cause",
				Contribution: contribution,
				Evidence: map[string]float64{
					"tier_wait_correlation": tierWaitCorrelation,
					"rank_priority_matches": float64(rankPriorityRecords),
					"mean_wait_ratio":       report.MeanWaitRatio,
					"max_mean_wait_seconds": maximumMean.Seconds(),
					"min_mean_wait_seconds": minimumMean.Seconds(),
				},
				Explanation: "排名降序锚点选择使高分段持续先进入匹配；分段越高等待越短，偏差可直接定位到 rank_priority_order。",
			}
			report.PrimaryCause = &cause
			report.Causes = append(report.Causes, cause)
		} else if tierWaitCorrelation < -0.5 {
			cause := RuleCause{
				RuleID:       RuleRankPriorityOrder,
				RuleName:     RuleDisplayName(RuleRankPriorityOrder),
				Severity:     "root_cause",
				Contribution: clamp(math.Abs(tierWaitCorrelation), 0, 0.9),
				Evidence: map[string]float64{
					"tier_wait_correlation": tierWaitCorrelation,
					"mean_wait_ratio":       report.MeanWaitRatio,
				},
				Explanation: "等待时间与分段呈强负相关，尽管 trace 中的主导规则名称不同，仍应优先审查段位排序规则。",
			}
			report.PrimaryCause = &cause
			report.Causes = append(report.Causes, cause)
		}

		if compatibilityRejections > 0 {
			contribution := clamp(compatibilityRejections/math.Max(1, compatibilityChecks), 0, 0.45)
			cause := RuleCause{
				RuleID:       RuleRankCompatibility,
				RuleName:     RuleDisplayName(RuleRankCompatibility),
				Severity:     "contributing",
				Contribution: contribution,
				Evidence: map[string]float64{
					"compatibility_checks":  compatibilityChecks,
					"compatibility_rejects": compatibilityRejections,
				},
				Explanation: "兼容窗口过滤拒绝了大量跨分段候选，可能延长低分段等待；需结合等待扩窗参数评估。",
			}
			report.Causes = append(report.Causes, cause)
			if report.PrimaryCause == nil {
				primary := cause
				report.PrimaryCause = &primary
			}
		}
	} else if report.WithinTolerance && len(tiers) >= 2 {
		if equityRecords > 0 {
			report.Causes = append(report.Causes, RuleCause{
				RuleID:       RuleSegmentEquity,
				RuleName:     RuleDisplayName(RuleSegmentEquity),
				Severity:     "mitigation",
				Contribution: clamp(1-(report.MeanWaitRatio-1), 0, 1),
				Evidence: map[string]float64{
					"equity_records":  float64(equityRecords),
					"mean_wait_ratio": report.MeanWaitRatio,
				},
				Explanation: "分段轮转与等待老化把各分段的锚点机会拉平，实际等待比位于验收阈值内。",
			})
		}
		if fifoRecords > 0 {
			report.Causes = append(report.Causes, RuleCause{
				RuleID:       RuleFIFOOrder,
				RuleName:     RuleDisplayName(RuleFIFOOrder),
				Severity:     "mitigation",
				Contribution: 0.2,
				Evidence:     map[string]float64{"fifo_records": float64(fifoRecords)},
				Explanation:  "同分段 FIFO 避免了段位或评分覆盖入队顺序。",
			})
		}
	}

	report.Conclusion = buildBiasConclusion(report)
	return report
}

// DiagnoseRun adds tick budget and arrival-pattern evidence to a record-based
// diagnosis.
func DiagnoseRun(input DiagnosisInput) BiasReport {
	report := DiagnoseBias(input.Records, input.Thresholds)
	if !input.EvaluatedAt.IsZero() {
		report.GeneratedAt = input.EvaluatedAt
	}

	if len(input.Remaining) > 0 {
		byTier := make(map[int]int)
		for _, player := range input.Remaining {
			byTier[player.Tier]++
		}
		evidence := map[string]float64{"remaining_players": float64(len(input.Remaining))}
		for tier, count := range byTier {
			evidence[fmt.Sprintf("remaining_tier_%d", tier)] = float64(count)
		}
		cause := RuleCause{
			RuleID:       RuleResourceBudget,
			RuleName:     RuleDisplayName(RuleResourceBudget),
			Severity:     "contributing",
			Contribution: 0.35,
			Evidence:     evidence,
			Explanation:  "模拟结束时仍有玩家留在队列；每 tick 的候选、比较和成组上限限制了吞吐，可能放大尾部等待。",
		}
		report.Causes = append(report.Causes, cause)
		if !report.WithinTolerance && report.PrimaryCause == nil {
			primary := cause
			report.PrimaryCause = &primary
		}
	}

	cappedTicks := 0
	comparisonCapTicks := 0
	for _, tick := range input.Ticks {
		if tick.BudgetExhausted {
			cappedTicks++
		}
		if tick.CapRule == RuleResourceBudget && strings.Contains(tick.CapReason, "comparison cap") {
			comparisonCapTicks++
		}
	}
	if cappedTicks > 0 {
		for i := range report.Causes {
			if report.Causes[i].RuleID == RuleResourceBudget {
				report.Causes[i].Evidence["capped_ticks"] = float64(cappedTicks)
				report.Causes[i].Evidence["comparison_cap_ticks"] = float64(comparisonCapTicks)
			}
		}
	}

	if len(input.Records) >= 2 {
		tierValues := make([]float64, 0, len(input.Records))
		arrivalValues := make([]float64, 0, len(input.Records))
		for _, record := range input.Records {
			tierValues = append(tierValues, float64(record.Player.Tier))
			arrivalValues = append(arrivalValues, float64(record.Player.JoinedAt.UnixNano()))
		}
		arrivalCorrelation := pearsonCorrelation(tierValues, arrivalValues)
		if arrivalCorrelation < -0.4 {
			cause := RuleCause{
				RuleID:       RuleArrivalPattern,
				RuleName:     RuleDisplayName(RuleArrivalPattern),
				Severity:     "external_input",
				Contribution: clamp(math.Abs(arrivalCorrelation)*0.4, 0, 0.4),
				Evidence:     map[string]float64{"tier_arrival_correlation": arrivalCorrelation},
				Explanation:  "高分段玩家更早到达；这是输入分布差异，不是排序规则本身，但会与排序偏差叠加。",
			}
			report.Causes = append(report.Causes, cause)
			if !report.WithinTolerance && report.PrimaryCause == nil {
				primary := cause
				report.PrimaryCause = &primary
			}
		}
	}

	report.Conclusion = buildBiasConclusion(report)
	return report
}

func segmentWaitStats(tier int, waits []time.Duration) SegmentWaitStats {
	sorted := append([]time.Duration(nil), waits...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sum time.Duration
	for _, wait := range sorted {
		sum += wait
	}
	return SegmentWaitStats{
		Tier:       tier,
		Count:      len(sorted),
		MinWait:    sorted[0],
		MeanWait:   sum / time.Duration(len(sorted)),
		MedianWait: durationQuantile(sorted, 0.50),
		P95Wait:    durationQuantile(sorted, 0.95),
		MaxWait:    sorted[len(sorted)-1],
	}
}

func durationQuantile(sorted []time.Duration, quantile float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(quantile*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func durationRatio(maximum, minimum time.Duration) float64 {
	if minimum > 0 {
		return float64(maximum) / float64(minimum)
	}
	if maximum > 0 {
		// Durations are nanoseconds. Use a one-nanosecond baseline so the
		// report remains finite and JSON-serializable when one segment has
		// zero mean wait.
		return float64(maximum)
	}
	return 1
}

func minDuration(left, right time.Duration) time.Duration {
	if left < right {
		return left
	}
	return right
}

func maxDuration(left, right time.Duration) time.Duration {
	if left > right {
		return left
	}
	return right
}

func normalizeEquityThresholds(thresholds EquityThresholds) EquityThresholds {
	defaults := DefaultConfig().Equity
	if thresholds.MaxMeanWaitRatio == 0 {
		thresholds.MaxMeanWaitRatio = defaults.MaxMeanWaitRatio
	}
	if thresholds.MaxP95WaitRatio == 0 {
		thresholds.MaxP95WaitRatio = defaults.MaxP95WaitRatio
	}
	return thresholds
}

func uniqueMatchTraces(records []WaitRecord) map[int][]RuleStep {
	traces := make(map[int][]RuleStep)
	for _, record := range records {
		if _, exists := traces[record.MatchSequence]; !exists {
			traces[record.MatchSequence] = record.Rules
		}
	}
	return traces
}

func pearsonCorrelation(left, right []float64) float64 {
	if len(left) != len(right) || len(left) < 2 {
		return 0
	}
	var sumLeft, sumRight float64
	for i := range left {
		sumLeft += left[i]
		sumRight += right[i]
	}
	count := float64(len(left))
	meanLeft := sumLeft / count
	meanRight := sumRight / count

	var covariance, varianceLeft, varianceRight float64
	for i := range left {
		dx := left[i] - meanLeft
		dy := right[i] - meanRight
		covariance += dx * dy
		varianceLeft += dx * dx
		varianceRight += dy * dy
	}
	if varianceLeft == 0 || varianceRight == 0 {
		return 0
	}
	return covariance / math.Sqrt(varianceLeft*varianceRight)
}

func clamp(value, minimum, maximum float64) float64 {
	if value < minimum {
		return minimum
	}
	if value > maximum {
		return maximum
	}
	return value
}

func buildBiasConclusion(report BiasReport) string {
	if report.PrimaryCause != nil {
		cause := report.PrimaryCause
		return fmt.Sprintf(
			"等待偏差未达标：平均等待比 %.2f（阈值 %.2f），P95 等待比 %.2f（阈值 %.2f）。定位主因规则 %s（%s）：%s",
			report.MeanWaitRatio, report.Thresholds.MaxMeanWaitRatio,
			report.P95WaitRatio, report.Thresholds.MaxP95WaitRatio,
			cause.RuleID, cause.RuleName, cause.Explanation,
		)
	}
	if !report.WithinTolerance {
		return fmt.Sprintf(
			"等待偏差未达标：平均等待比 %.2f（阈值 %.2f），P95 等待比 %.2f（阈值 %.2f）；规则 trace 已记录容量、兼容性和到队证据，但没有单一主导排序规则。",
			report.MeanWaitRatio, report.Thresholds.MaxMeanWaitRatio,
			report.P95WaitRatio, report.Thresholds.MaxP95WaitRatio,
		)
	}
	return fmt.Sprintf(
		"不同分段等待时间偏差在可接受范围：平均等待比 %.2f <= %.2f，P95 等待比 %.2f <= %.2f；未发现造成系统性偏差的主导规则，分段公平规则正在生效。",
		report.MeanWaitRatio, report.Thresholds.MaxMeanWaitRatio,
		report.P95WaitRatio, report.Thresholds.MaxP95WaitRatio,
	)
}
