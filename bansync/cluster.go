package bansync

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ClusterConfig configures the in-process cluster model. A production
// deployment replaces the transport with gRPC/QUIC while keeping the same
// event log, cursor exchange, and deterministic conflict resolution.
type ClusterConfig struct {
	PropagationLimit       time.Duration
	SyncInterval           time.Duration
	LinkLatency            time.Duration
	LocalNode              NodeID
	RiskPolicy             RiskPolicy
	Now                    func() time.Time
	Sleep                  func(time.Duration)
	DisableAutoPropagation bool
}

func DefaultClusterConfig() ClusterConfig {
	return ClusterConfig{
		PropagationLimit: PropagationLimit,
		SyncInterval:     DefaultSyncInterval,
		LinkLatency:      DefaultLinkLatency,
		RiskPolicy:       DefaultRiskPolicy(),
	}
}

func (c ClusterConfig) normalized() ClusterConfig {
	defaults := DefaultClusterConfig()
	if c.PropagationLimit <= 0 {
		c.PropagationLimit = defaults.PropagationLimit
	}
	if c.SyncInterval <= 0 {
		c.SyncInterval = defaults.SyncInterval
	}
	if c.LinkLatency < 0 {
		c.LinkLatency = 0
	}
	if c.RiskPolicy == (RiskPolicy{}) {
		c.RiskPolicy = defaults.RiskPolicy
	} else {
		c.RiskPolicy = c.RiskPolicy.normalized()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

type directionalEdge struct {
	from NodeID
	to   NodeID
}

type trafficCounters struct {
	syncs     atomic.Int64
	transfers atomic.Int64
	actual    atomic.Int64
	baseline  atomic.Int64
}

// Cluster coordinates nodes, link failures, propagation, and anti-entropy.
type Cluster struct {
	cfg ClusterConfig

	mu      sync.RWMutex
	nodes   map[NodeID]*Node
	blocked map[directionalEdge]bool

	syncMu  sync.Mutex
	traffic trafficCounters

	startMu sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewCluster(cfg ClusterConfig) *Cluster {
	return &Cluster{
		cfg:     cfg.normalized(),
		nodes:   make(map[NodeID]*Node),
		blocked: make(map[directionalEdge]bool),
	}
}

// AddNode creates a replica. Nodes are fully connected unless links are cut
// explicitly, which keeps the default acceptance cluster equivalent to a
// healthy service mesh.
func (c *Cluster) AddNode(id NodeID) (*Node, error) {
	if id == "" {
		return nil, ErrEmptyNodeID
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[id]; ok {
		return nil, ErrNodeExists
	}
	node, err := NewNode(id, NodeConfig{Now: c.cfg.Now})
	if err != nil {
		return nil, err
	}
	c.nodes[id] = node
	return node, nil
}

func (c *Cluster) Node(id NodeID) (*Node, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	node, ok := c.nodes[id]
	return node, ok
}

// MustNode returns a node or panics. It is intended for startup wiring and
// tests where the node ID is already known to be valid.
func (c *Cluster) MustNode(id NodeID) *Node {
	node, ok := c.Node(id)
	if !ok {
		panic("bansync: unknown node " + string(id))
	}
	return node
}

func (c *Cluster) NodeIDs() []NodeID {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ids := make([]NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Disconnect cuts both directions between a and b.
func (c *Cluster) Disconnect(a, b NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[a]; !ok {
		return ErrUnknownNode
	}
	if _, ok := c.nodes[b]; !ok {
		return ErrUnknownNode
	}
	c.blocked[directionalEdge{from: a, to: b}] = true
	c.blocked[directionalEdge{from: b, to: a}] = true
	return nil
}

// Connect restores both directions between a and b.
func (c *Cluster) Connect(a, b NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[a]; !ok {
		return ErrUnknownNode
	}
	if _, ok := c.nodes[b]; !ok {
		return ErrUnknownNode
	}
	delete(c.blocked, directionalEdge{from: a, to: b})
	delete(c.blocked, directionalEdge{from: b, to: a})
	return nil
}

// Isolate cuts every current and future link involving id. Future nodes are
// connected to all existing nodes by default, so call Isolate again after
// adding a node if strict isolation is required.
func (c *Cluster) Isolate(id NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[id]; !ok {
		return ErrUnknownNode
	}
	for other := range c.nodes {
		if other == id {
			continue
		}
		c.blocked[directionalEdge{from: id, to: other}] = true
		c.blocked[directionalEdge{from: other, to: id}] = true
	}
	return nil
}

// Heal restores every link. Anti-entropy then fills the gaps on the next Sync
// or background tick.
func (c *Cluster) Heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.blocked)
}

func (c *Cluster) Ban(ctx context.Context, player PlayerID, reason string, evidence []Signal) (BanResult, error) {
	origin, err := c.defaultOrigin()
	if err != nil {
		return BanResult{}, err
	}
	return c.BanFrom(ctx, origin, player, reason, evidence)
}

func (c *Cluster) BanFrom(ctx context.Context, origin NodeID, player PlayerID, reason string, evidence []Signal) (BanResult, error) {
	return c.banFrom(ctx, origin, ActionBan, player, reason, 0, evidence)
}

func (c *Cluster) BanForFrom(ctx context.Context, origin NodeID, player PlayerID, reason string, duration time.Duration, evidence []Signal) (BanResult, error) {
	return c.banFrom(ctx, origin, ActionBan, player, reason, duration, evidence)
}

func (c *Cluster) Unban(ctx context.Context, player PlayerID, reason string) (BanResult, error) {
	origin, err := c.defaultOrigin()
	if err != nil {
		return BanResult{}, err
	}
	return c.UnbanFrom(ctx, origin, player, reason)
}

func (c *Cluster) UnbanFrom(ctx context.Context, origin NodeID, player PlayerID, reason string) (BanResult, error) {
	return c.banFrom(ctx, origin, ActionUnban, player, reason, 0, nil)
}

func (c *Cluster) banFrom(ctx context.Context, origin NodeID, action Action, player PlayerID, reason string, duration time.Duration, evidence []Signal) (BanResult, error) {
	node, ok := c.Node(origin)
	if !ok {
		return BanResult{}, ErrUnknownNode
	}

	start := time.Now()
	trafficBefore := c.Traffic()
	event, err := node.write(action, player, reason, duration, evidence)
	if err != nil {
		return BanResult{}, err
	}
	result := BanResult{Event: event}

	if !c.cfg.DisableAutoPropagation {
		propagationCtx, cancel := c.withPropagationDeadline(ctx, start)
		defer cancel()
		err = c.propagate(propagationCtx, origin)
		if err != nil {
			c.finishResult(&result, event.ID, start, trafficBefore)
			return result, err
		}

		// A node behind on an earlier stream can buffer the new event rather
		// than apply it. Fall back to cursor-based anti-entropy only when that
		// rare condition is observed.
		if c.connectedNodeMissing(origin, event.ID) {
			_, _ = c.Sync(propagationCtx)
		}
		c.finishResult(&result, event.ID, start, trafficBefore)
		if c.connectedNodeMissing(origin, event.ID) {
			return result, ErrPropagation
		}
		return result, nil
	}

	c.finishResult(&result, event.ID, start, trafficBefore)
	return result, nil
}

func (c *Cluster) finishResult(result *BanResult, id EventID, start time.Time, before TrafficStats) {
	nodes := c.NodeIDs()
	for _, nodeID := range nodes {
		node, _ := c.Node(nodeID)
		if node.HasEvent(id) {
			result.Reached = append(result.Reached, nodeID)
		} else {
			result.Unreachable = append(result.Unreachable, nodeID)
		}
	}
	after := c.Traffic()
	result.Traffic = TrafficStats{
		Syncs:         after.Syncs - before.Syncs,
		Transfers:     after.Transfers - before.Transfers,
		ActualBytes:   after.ActualBytes - before.ActualBytes,
		BaselineBytes: after.BaselineBytes - before.BaselineBytes,
	}
	result.Elapsed = time.Since(start)
}

func (c *Cluster) withPropagationDeadline(ctx context.Context, start time.Time) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	limit := start.Add(c.cfg.PropagationLimit)
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(limit) {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, limit)
}

func (c *Cluster) defaultOrigin() (NodeID, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cfg.LocalNode != "" {
		if _, ok := c.nodes[c.cfg.LocalNode]; ok {
			return c.cfg.LocalNode, nil
		}
	}
	if len(c.nodes) == 0 {
		return "", ErrUnknownNode
	}
	ids := make([]NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids[0], nil
}

// SubmitEvidence runs the auto-ban policy. Only a RiskBan decision writes a
// ban; reviews and weak evidence leave the player admitted.
func (c *Cluster) SubmitEvidence(ctx context.Context, origin NodeID, player PlayerID, signals []Signal) (Assessment, *BanResult, error) {
	assessment := c.cfg.RiskPolicy.Assess(signals)
	if assessment.Decision != RiskBan {
		return assessment, nil, nil
	}
	result, err := c.BanFrom(ctx, origin, player, "automatic risk ban", signals)
	if err != nil {
		return assessment, &result, err
	}
	return assessment, &result, nil
}

func (c *Cluster) connectedNodeMissing(origin NodeID, id EventID) bool {
	reachable := c.reachableFrom(origin)
	for nodeID := range reachable {
		node, ok := c.Node(nodeID)
		if ok && !node.HasEvent(id) {
			return true
		}
	}
	return false
}

func (c *Cluster) reachableFrom(origin NodeID) map[NodeID]struct{} {
	c.mu.RLock()
	defer c.mu.RUnlock()
	reachable := map[NodeID]struct{}{origin: {}}
	if _, ok := c.nodes[origin]; !ok {
		return reachable
	}
	queue := []NodeID{origin}
	for len(queue) > 0 {
		from := queue[0]
		queue = queue[1:]
		for to := range c.nodes {
			if _, seen := reachable[to]; seen {
				continue
			}
			if c.blocked[directionalEdge{from: from, to: to}] {
				continue
			}
			reachable[to] = struct{}{}
			queue = append(queue, to)
		}
	}
	return reachable
}

type propagationJob struct {
	from NodeID
	to   NodeID
}

func (c *Cluster) propagate(ctx context.Context, origin NodeID) error {
	c.mu.RLock()
	nodes := make(map[NodeID]*Node, len(c.nodes))
	for id, node := range c.nodes {
		nodes[id] = node
	}
	blocked := make(map[directionalEdge]bool, len(c.blocked))
	for edge, down := range c.blocked {
		blocked[edge] = down
	}
	c.mu.RUnlock()

	ordered := make([]NodeID, 0, len(nodes))
	for id := range nodes {
		ordered = append(ordered, id)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })

	visited := map[NodeID]bool{origin: true}
	frontier := []NodeID{origin}
	for len(frontier) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		jobs := make([]propagationJob, 0)
		scheduled := make(map[NodeID]bool)
		for _, from := range frontier {
			for _, to := range ordered {
				if visited[to] || scheduled[to] || blocked[directionalEdge{from: from, to: to}] {
					continue
				}
				scheduled[to] = true
				jobs = append(jobs, propagationJob{from: from, to: to})
			}
		}
		if len(jobs) == 0 {
			break
		}

		var wg sync.WaitGroup
		var firstErr error
		var errMu sync.Mutex
		for _, job := range jobs {
			job := job
			wg.Add(1)
			go func() {
				defer wg.Done()
				source := nodes[job.from]
				targetNode := nodes[job.to]
				missing := source.EventsSince(targetNode.Version())
				if len(missing) == 0 {
					return
				}
				payload := encodeEvents(missing)
				if err := c.wait(ctx, c.cfg.LinkLatency); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				decoded, err := decodeEvents(payload)
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				if _, err := targetNode.Merge(decoded); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				c.traffic.actual.Add(int64(len(payload)))
				c.traffic.baseline.Add(int64(len(payload)))
				c.traffic.transfers.Add(1)
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
		next := make([]NodeID, 0, len(jobs))
		for _, job := range jobs {
			visited[job.to] = true
			next = append(next, job.to)
		}
		frontier = next
	}

	return nil
}

func (c *Cluster) wait(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if duration <= 0 {
		return nil
	}
	if c.cfg.Sleep != nil {
		c.cfg.Sleep(duration)
		return ctx.Err()
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Sync runs cursor-based anti-entropy over every connected pair until no new
// events move. It is the repair path after partitions, packet loss, or a node
// restart.
func (c *Cluster) Sync(ctx context.Context) (SyncReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	start := time.Now()
	before := c.Traffic()
	c.traffic.syncs.Add(1)

	c.mu.RLock()
	nodes := make(map[NodeID]*Node, len(c.nodes))
	for id, node := range c.nodes {
		nodes[id] = node
	}
	blocked := make(map[directionalEdge]bool, len(c.blocked))
	for edge, down := range c.blocked {
		blocked[edge] = down
	}
	c.mu.RUnlock()

	ordered := make([]NodeID, 0, len(nodes))
	for id := range nodes {
		ordered = append(ordered, id)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })

	report := SyncReport{}
	maxRounds := len(ordered) + 1
	for round := 0; round < maxRounds; round++ {
		if err := ctx.Err(); err != nil {
			c.finishSyncReport(&report, before, start)
			return report, err
		}
		roundTransfers := 0
		for i := 0; i < len(ordered); i++ {
			for j := i + 1; j < len(ordered); j++ {
				a, b := nodes[ordered[i]], nodes[ordered[j]]
				transfers, events, err := c.syncPair(ctx, a, b, blocked)
				if err != nil {
					c.finishSyncReport(&report, before, start)
					return report, err
				}
				roundTransfers += transfers
				report.Events += events
			}
		}
		report.Rounds++
		if roundTransfers == 0 {
			break
		}
	}
	c.finishSyncReport(&report, before, start)
	return report, nil
}

func (c *Cluster) syncPair(ctx context.Context, a, b *Node, blocked map[directionalEdge]bool) (int, int, error) {
	transfers := 0
	events := 0

	if !blocked[directionalEdge{from: a.id, to: b.id}] {
		moved, count, err := c.syncDirection(ctx, a, b)
		if err != nil {
			return transfers, events, err
		}
		transfers += moved
		events += count
	}
	if !blocked[directionalEdge{from: b.id, to: a.id}] {
		moved, count, err := c.syncDirection(ctx, b, a)
		if err != nil {
			return transfers, events, err
		}
		transfers += moved
		events += count
	}
	return transfers, events, nil
}

func (c *Cluster) syncDirection(ctx context.Context, source, target *Node) (int, int, error) {
	targetVersion := target.Version()
	versionPayload := encodeVersionVector(targetVersion)
	if err := c.wait(ctx, c.cfg.LinkLatency); err != nil {
		return 0, 0, err
	}
	decodedVersion, err := decodeVersionVector(versionPayload)
	if err != nil {
		return 0, 0, err
	}
	missing := source.EventsSince(decodedVersion)
	eventPayload := encodeEvents(missing)
	baseline := encodeEvents(source.Events())

	c.traffic.actual.Add(int64(len(versionPayload) + len(eventPayload)))
	c.traffic.baseline.Add(int64(len(baseline)))

	if err := c.wait(ctx, c.cfg.LinkLatency); err != nil {
		return 0, 0, err
	}
	decoded, err := decodeEvents(eventPayload)
	if err != nil {
		return 0, 0, err
	}
	if _, err := target.Merge(decoded); err != nil {
		return 0, 0, err
	}
	if len(missing) == 0 {
		return 0, 0, nil
	}
	c.traffic.transfers.Add(1)
	return 1, len(missing), nil
}

func (c *Cluster) finishSyncReport(report *SyncReport, before TrafficStats, start time.Time) {
	after := c.Traffic()
	report.Transfers = int(after.Transfers - before.Transfers)
	report.ActualBytes = after.ActualBytes - before.ActualBytes
	report.BaselineBytes = after.BaselineBytes - before.BaselineBytes
	report.Duration = time.Since(start)
}

// Converged reports whether every node has applied the same event prefixes.
func (c *Cluster) Converged() bool {
	nodes := c.NodeIDs()
	if len(nodes) <= 1 {
		return true
	}
	first, _ := c.Node(nodes[0])
	base := first.Version()
	for _, id := range nodes[1:] {
		node, _ := c.Node(id)
		if !node.Version().Equal(base) {
			return false
		}
	}
	return true
}

func (c *Cluster) Traffic() TrafficStats {
	return TrafficStats{
		Syncs:         c.traffic.syncs.Load(),
		Transfers:     c.traffic.transfers.Load(),
		ActualBytes:   c.traffic.actual.Load(),
		BaselineBytes: c.traffic.baseline.Load(),
	}
}

func (c *Cluster) ResetTraffic() {
	c.traffic.syncs.Store(0)
	c.traffic.transfers.Store(0)
	c.traffic.actual.Store(0)
	c.traffic.baseline.Store(0)
}

// Start launches the anti-entropy loop. It immediately repairs any existing
// gaps and then repeats at SyncInterval.
func (c *Cluster) Start(ctx context.Context) {
	c.startMu.Lock()
	defer c.startMu.Unlock()
	if c.cancel != nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	loopCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		_, _ = c.Sync(loopCtx)
		ticker := time.NewTicker(c.cfg.SyncInterval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				_, _ = c.Sync(loopCtx)
			}
		}
	}()
}

// Stop terminates the background anti-entropy loop.
func (c *Cluster) Stop() {
	c.startMu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.startMu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
}
