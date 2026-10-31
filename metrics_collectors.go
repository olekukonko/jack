package jack

import "sort"

// metricSet is a small helper that keeps the per-component collectors terse.
type metricSet struct {
	sink   MetricSink
	prefix string
}

// u emits a monotonic counter.
func (m metricSet) u(name, help string, v uint64) {
	m.sink(MetricSample{Name: m.prefix + "_" + name, Help: help, Type: MetricCounter, Value: int64(v)})
}

// i emits a gauge.
func (m metricSet) i(name, help string, v int64) {
	m.sink(MetricSample{Name: m.prefix + "_" + name, Help: help, Value: v})
}

// labelled emits a gauge carrying labels.
func (m metricSet) labelled(name, help string, v int64, labels map[string]string) {
	m.sink(MetricSample{Name: m.prefix + "_" + name, Help: help, Value: v, Labels: labels})
}

// labelledCounter emits a counter carrying labels.
func (m metricSet) labelledCounter(name, help string, v int64, labels map[string]string) {
	m.sink(MetricSample{Name: m.prefix + "_" + name, Help: help, Type: MetricCounter, Value: v, Labels: labels})
}

// priorityLabel renders a Priority for use as a metric label.
func priorityLabel(p Priority) string {
	switch p {
	case PriorityCritical:
		return "critical"
	case PriorityHigh:
		return "high"
	case PriorityMedium:
		return "medium"
	case PriorityLow:
		return "low"
	default:
		return "unknown"
	}
}

// CollectMetrics implements MetricsCollector for Pool.
func (p *Pool) CollectMetrics(sink MetricSink) {
	if p == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "pool"}
	m.u("tasks_submitted", "Tasks accepted into the queue", p.metrics.TasksSubmitted.Load())
	m.u("tasks_completed", "Tasks finished without error", p.metrics.TasksCompleted.Load())
	m.u("tasks_failed", "Tasks that returned an error or panicked", p.metrics.TasksFailed.Load())
	m.u("tasks_rejected", "Tasks rejected because the pool was full or closed", p.metrics.TasksRejected.Load())
	m.u("panics_recovered", "Panics recovered inside task execution", p.metrics.PanicsRecovered.Load())
	m.i("queue_depth", "Tasks waiting in the queue", p.metrics.QueueDepth.Load())
	m.i("max_queue_depth", "High-water mark of queue_depth", p.metrics.MaxQueueDepth.Load())
	m.i("total_duration_ns", "Cumulative task execution time in nanoseconds", p.metrics.TotalDurationNs.Load())
	m.i("active_workers", "Workers currently executing a task", p.metrics.ActiveWorkers.Load())
}

// CollectMetrics implements MetricsCollector for Queue.
func (q *Queue) CollectMetrics(sink MetricSink) {
	if q == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "queue"}
	m.u("enqueued", "Items accepted into the queue", q.metrics.Enqueued.Load())
	m.u("dequeued", "Items handed to the handler", q.metrics.Dequeued.Load())
	m.u("dropped", "Items discarded after dequeue (item timeout)", q.metrics.Dropped.Load())
	m.u("timeouts", "Items that exceeded their queue deadline", q.metrics.Timeouts.Load())
	m.u("saturated", "Enqueue attempts rejected because a bin was full", q.metrics.Saturated.Load())
	m.i("depth", "Items currently queued across all priorities", q.metrics.Depth.Load())
	m.i("max_depth", "High-water mark of depth", q.metrics.MaxDepth.Load())
}

// CollectMetrics implements MetricsCollector for Semaphore.
func (s *Semaphore) CollectMetrics(sink MetricSink) {
	if s == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "semaphore"}
	m.i("capacity", "Total slot capacity", s.capacity)
	m.i("available", "Slots currently free", int64(s.Available()))
	m.u("acquired_fast", "Lock-free acquisitions", s.metrics.AcquiredFast.Load())
	m.u("acquired_slow", "Acquisitions that had to queue", s.metrics.AcquiredSlow.Load())
	m.u("released", "Released slots", s.metrics.Released.Load())
	m.u("rejected", "Waiters that gave up or were shed", s.metrics.Rejected.Load())
	m.u("timeouts", "Waiters evicted by CoDel", s.metrics.Timeouts.Load())
	m.i("queue_depth", "Waiters currently queued", s.metrics.QueueDepth.Load())
	m.i("max_queue_depth", "High-water mark of queue_depth", s.metrics.MaxQueueDepth.Load())
}

// CollectMetrics implements MetricsCollector for RateLimiter.
func (r *RateLimiter) CollectMetrics(sink MetricSink) {
	if r == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "ratelimiter"}
	m.i("burst", "Maximum token capacity", r.burst)
	m.i("tokens", "Tokens currently available", r.Tokens())
	m.u("allowed_fast", "Tokens granted without queueing", r.metrics.AllowedFast.Load())
	m.u("allowed_slow", "Tokens granted to queued waiters", r.metrics.AllowedSlow.Load())
	m.u("rejected", "Waiters that timed out or were shed", r.metrics.Rejected.Load())
	m.u("tokens_consumed", "Tokens consumed", r.metrics.TokensConsumed.Load())
	m.u("tokens_refilled", "Tokens restored by time-based refill", r.metrics.TokensRefilled.Load())
	m.i("queue_depth", "Waiters currently queued", r.metrics.QueueDepth.Load())
	m.i("max_queue_depth", "High-water mark of queue_depth", r.metrics.MaxQueueDepth.Load())

	if rm := r.reserveMetrics; rm != nil {
		m.u("reservations_created", "Reservations granted", rm.Reserved.Load())
		m.u("reservations_used", "Reservations consumed via Wait", rm.Used.Load())
		m.u("reservations_dropped", "Reservations cancelled before use", rm.Dropped.Load())
		m.u("reservations_expired", "Reservations that expired during Wait", rm.Expired.Load())
	}
}

// CollectMetrics implements MetricsCollector for Breaker.
func (b *Breaker) CollectMetrics(sink MetricSink) {
	if b == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "breaker"}
	state := b.State()
	m.labelled("state", "Circuit state (0=closed, 1=open, 2=half-open)", int64(state),
		map[string]string{"state": state.String(), "breaker": b.Name()})
	m.u("requests", "Calls attempted", b.metrics.Requests.Load())
	m.u("successes", "Calls that returned nil", b.metrics.Successes.Load())
	m.u("failures", "Calls that returned an error", b.metrics.Failures.Load())
	m.u("rejections", "Calls rejected while the circuit was open", b.metrics.Rejections.Load())
	m.u("timeouts", "Calls that exceeded their deadline", b.metrics.Timeouts.Load())
	m.u("state_changes", "State transitions", b.metrics.StateChanges.Load())
	m.i("consecutive_successes", "Successes since the last failure", b.metrics.ConsecSuccess.Load())
	m.i("consecutive_failures", "Failures since the last success", b.metrics.ConsecFailure.Load())
}

// CollectMetrics implements MetricsCollector for AdaptiveLimiter.
func (a *AdaptiveLimiter) CollectMetrics(sink MetricSink) {
	if a == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "adaptive"}
	m.i("current_limit", "Live concurrency limit", a.metrics.CurrentLimit.Load())
	m.i("in_flight", "Calls currently executing", a.metrics.CurrentInFlight.Load())
	m.i("avg_rtt_ns", "Smoothed round-trip time in nanoseconds", a.metrics.AvgRTTNs.Load())
	m.u("acquired", "Successful acquisitions", a.metrics.Acquired.Load())
	m.u("rejected", "Rejections while at the limit", a.metrics.Rejected.Load())
	m.u("limit_increases", "Times the limit was raised", a.metrics.LimitIncr.Load())
	m.u("limit_decreases", "Times the limit was lowered", a.metrics.LimitDecr.Load())
}

// CollectMetrics implements MetricsCollector for Bulkhead, emitting one series
// per partition with a "partition" label.
func (b *Bulkhead) CollectMetrics(sink MetricSink) {
	if b == nil || sink == nil {
		return
	}
	b.mu.RLock()
	partitions := make(map[string]*Semaphore, len(b.partitions))
	for name, sem := range b.partitions {
		partitions[name] = sem
	}
	b.mu.RUnlock()

	names := make([]string, 0, len(partitions))
	for name := range partitions {
		names = append(names, name)
	}
	sort.Strings(names)

	m := metricSet{sink: sink, prefix: "bulkhead"}
	for _, name := range names {
		sem := partitions[name]
		labels := map[string]string{"partition": name}
		m.labelled("capacity", "Partition slot capacity", sem.capacity, labels)
		m.labelled("available", "Free slots in the partition", int64(sem.Available()), labels)
		m.labelledCounter("acquired_fast", "Lock-free acquisitions", int64(sem.metrics.AcquiredFast.Load()), labels)
		m.labelledCounter("acquired_slow", "Queued acquisitions", int64(sem.metrics.AcquiredSlow.Load()), labels)
		m.labelledCounter("rejected", "Rejected acquisitions", int64(sem.metrics.Rejected.Load()), labels)
		m.labelledCounter("timeouts", "Waiters evicted by CoDel", int64(sem.metrics.Timeouts.Load()), labels)
		m.labelled("queue_depth", "Waiters currently queued", sem.metrics.QueueDepth.Load(), labels)
		m.labelled("max_queue_depth", "High-water mark of queue_depth", sem.metrics.MaxQueueDepth.Load(), labels)
	}
}

// CollectMetrics implements MetricsCollector for Flight.
func (f *Flight) CollectMetrics(sink MetricSink) {
	if f == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "flight"}
	m.u("leaders", "Calls that executed the function", f.metrics.Leaders.Load())
	m.u("waiters", "Calls that joined an in-flight leader", f.metrics.Waiters.Load())
	m.u("served", "Waiters that received a shared result", f.metrics.Served.Load())
	m.u("canceled", "Waiters that gave up on their context", f.metrics.Canceled.Load())
	m.i("in_flight", "Keys currently being executed", f.metrics.InFlight.Load())
}

// CollectMetrics implements MetricsCollector for Leaser.
func (lm *Leaser) CollectMetrics(sink MetricSink) {
	if lm == nil || sink == nil {
		return
	}
	lm.mu.Lock()
	tracked := len(lm.leases)
	lm.mu.Unlock()

	m := metricSet{sink: sink, prefix: "leaser"}
	m.u("acquired", "Leases granted", lm.metrics.Acquired.Load())
	m.u("released", "Leases released by their holder", lm.metrics.Released.Load())
	m.u("expired", "Leases reclaimed by the reaper", lm.metrics.Expired.Load())
	m.i("active", "Leases currently held", lm.metrics.Active.Load())
	m.i("tracked", "Lease bookkeeping entries", int64(tracked))
}

// CollectMetrics implements MetricsCollector for Reaper.
func (r *Reaper) CollectMetrics(sink MetricSink) {
	if r == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "reaper"}
	m.u("touch_calls", "Touch calls", r.metrics.TouchCalls.Load())
	m.u("touch_at_calls", "TouchAt calls", r.metrics.TouchAtCalls.Load())
	m.u("remove_calls", "Remove calls", r.metrics.RemoveCalls.Load())
	m.u("clear_calls", "Clear calls", r.metrics.ClearCalls.Load())
	m.u("expired_total", "Entries that reached their deadline", r.metrics.ExpiredTotal.Load())
	m.u("expired_handled", "Expired entries handled successfully", r.metrics.ExpiredHandled.Load())
	m.u("expired_missed", "Expired entries that were missing", r.metrics.ExpiredMissed.Load())
	m.u("expired_errors", "Expired entries whose handler failed", r.metrics.ExpiredErrors.Load())
	m.i("active", "Entries currently tracked", r.metrics.ActiveTasks.Load())
	m.i("max_active", "High-water mark of active entries", r.metrics.MaxActiveTasks.Load())
	m.u("total_seen", "Entries ever tracked", r.metrics.TotalTasksSeen.Load())
	m.i("avg_expiration_ms", "Average handler duration in milliseconds", r.metrics.AvgExpirationMs.Load())
	m.i("min_expiration_ms", "Minimum handler duration in milliseconds", r.metrics.MinExpirationMs.Load())
	m.i("max_expiration_ms", "Maximum handler duration in milliseconds", r.metrics.MaxExpirationMs.Load())
	m.u("loop_iterations", "Prune loop iterations", r.metrics.LoopIterations.Load())
	m.u("signals_sent", "Wake signals sent to the prune loop", r.metrics.SignalsSent.Load())
}

// CollectMetrics implements MetricsCollector for Lifetime.
func (lm *Lifetime) CollectMetrics(sink MetricSink) {
	if lm == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "lifetime"}
	m.u("schedule_calls", "Schedule/ScheduleTimed calls", lm.metrics.ScheduleCalls.Load())
	m.u("reset_calls", "ResetTimed calls", lm.metrics.ResetCalls.Load())
	m.u("cancel_calls", "CancelTimed calls", lm.metrics.CancelCalls.Load())
	m.u("execute_calls", "ExecuteWithLifetime calls", lm.metrics.ExecuteCalls.Load())
	m.u("expired_total", "Timers that fired", lm.metrics.ExpiredTotal.Load())
	m.u("expired_handled", "Timed callbacks executed", lm.metrics.ExpiredHandled.Load())
	m.u("expired_missed", "Timers that were gone when they fired", lm.metrics.ExpiredMissed.Load())
	m.u("expired_errors", "Timed callbacks that panicked", lm.metrics.ExpiredErrors.Load())
	m.i("active_timers", "Timers currently scheduled", lm.metrics.ActiveTimers.Load())
	m.i("max_active_timers", "High-water mark of active timers", lm.metrics.MaxActiveTimers.Load())
	m.u("total_timers_seen", "Timers ever scheduled", lm.metrics.TotalTimersSeen.Load())
	m.i("avg_expiration_ms", "Average callback duration in milliseconds", lm.metrics.AvgExpirationMs.Load())
	m.u("loop_iterations", "Prune loop iterations", lm.metrics.LoopIterations.Load())
	m.u("signals_sent", "Wake signals sent to prune loops", lm.metrics.SignalsSent.Load())
}

// CollectMetrics implements MetricsCollector for Routines.
func (r *Routines) CollectMetrics(sink MetricSink) {
	if r == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "routines"}
	m.u("spawned", "Goroutines started", r.metrics.Spawned.Load())
	m.i("active", "Goroutines currently running", r.metrics.Active.Load())
	m.u("completed", "Goroutines that finished without error", r.metrics.Completed.Load())
	m.u("failed", "Goroutines that returned an error", r.metrics.Failed.Load())
	m.u("panicked", "Goroutines that panicked", r.metrics.Panicked.Load())
	m.u("cancelled", "Goroutines stopped by context cancellation", r.metrics.Cancelled.Load())
}

// CollectMetrics implements MetricsCollector for Accumulator.
func (a *Accumulator) CollectMetrics(sink MetricSink) {
	if a == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "accumulator"}
	m.u("flushes", "Batch flushes performed", a.metrics.Flushes.Load())
	m.u("items_added", "Items accepted", a.metrics.ItemsAdded.Load())
	m.u("items_flushed", "Items handed to the flush handler", a.metrics.ItemsFlushed.Load())
	m.u("errors", "Flush handler errors", a.metrics.Errors.Load())
	m.u("timer_flushes", "Flushes triggered by maxWait", a.metrics.TimerFlushes.Load())
	m.u("size_flushes", "Flushes triggered by maxSize", a.metrics.SizeFlushes.Load())
	m.i("buffered", "Items currently buffered", int64(a.Len()))
}

// CollectMetrics implements MetricsCollector for Coalescer.
func (c *Coalescer) CollectMetrics(sink MetricSink) {
	if c == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "coalescer"}
	m.u("batches", "Batches flushed", c.metrics.Batches.Load())
	m.u("items", "Items accepted", c.metrics.Items.Load())
	m.u("flushes", "Flush calls", c.metrics.Flushes.Load())
	m.u("errors", "Flush callback errors", c.metrics.Errors.Load())
}

// CollectMetrics implements MetricsCollector for Throttle, emitting the current
// rejection probability per priority tier.
func (t *Throttle) CollectMetrics(sink MetricSink) {
	if t == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "throttle"}
	m.u("requests_total", "Allow calls observed", t.metrics.RequestsTotal.Load())
	m.u("accepted", "Requests allowed", t.metrics.Accepted.Load())
	m.u("rejected_local", "Requests shed locally", t.metrics.RejectedLocal.Load())
	m.u("rejected_remote", "Upstream rejections reported", t.metrics.RejectedRemote.Load())
	for p := 0; p < priorityCount; p++ {
		m.labelled("rejection_probability", "Rejection probability in basis points (0-10000)",
			t.metrics.ThrottleProbs[p].Load(),
			map[string]string{"priority": priorityLabel(Priority(p))})
	}
}

// CollectMetrics implements MetricsCollector for HashRing.
func (r *HashRing) CollectMetrics(sink MetricSink) {
	if r == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "hashring"}
	m.i("nodes", "Physical nodes in the ring", int64(r.Len()))
	m.i("virtual_nodes", "Distinct points on the ring", int64(r.VirtualNodes()))
	m.i("replicas", "Virtual nodes generated per physical node", int64(r.Replicas()))
}

// CollectMetrics implements MetricsCollector for KeyedLocker.
func (l *KeyedLocker) CollectMetrics(sink MetricSink) {
	if l == nil || sink == nil {
		return
	}
	l.init(defaultKeyedStripes)
	m := metricSet{sink: sink, prefix: "keyedlocker"}
	m.i("stripes", "Number of lock stripes", int64(l.Stripes()))
	snap := l.Metrics()
	m.u("locks", "Successful acquisitions", snap.Locks.Load())
	m.u("unlocks", "Releases", snap.Unlocks.Load())
	m.u("contended", "Acquisitions that had to wait", snap.Contended.Load())
	m.u("rejected", "TryLock failures or cancelled waits", snap.Rejected.Load())
	m.u("unbalanced_unlocks", "Unlocks of an already-free stripe", snap.UnbalancedUnlocks.Load())
}

// CollectMetrics implements MetricsCollector for LRU.
func (c *LRU[K, V]) CollectMetrics(sink MetricSink) {
	if c == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "lru"}
	m.u("hits", "Cache hits", c.metrics.Hits.Load())
	m.u("misses", "Cache misses", c.metrics.Misses.Load())
	m.u("inserts", "Entries inserted", c.metrics.Inserts.Load())
	m.u("evictions", "Entries evicted for capacity", c.metrics.Evictions.Load())
	m.u("expirations", "Entries removed after their TTL", c.metrics.Expirations.Load())
	m.u("deletes", "Entries removed explicitly", c.metrics.Deletes.Load())
	m.i("size", "Entries currently cached", int64(c.Len()))
	m.i("capacity", "Maximum entries", int64(c.Cap()))
	m.u("loads", "GetOrLoad calls that executed the loader", c.metrics.Loads.Load())
	m.u("load_errors", "Loader failures", c.metrics.LoadErrors.Load())
	m.u("load_coalesced", "Callers that joined an in-flight load", c.metrics.LoadCoalesced.Load())
}

// CollectMetrics implements MetricsCollector for Doctor.
func (d *Doctor) CollectMetrics(sink MetricSink) {
	if d == nil || sink == nil {
		return
	}
	m := metricSet{sink: sink, prefix: "doctor"}
	m.i("patients_total", "Registered patients", d.metrics.PatientsTotal.Load())
	m.u("checks_total", "Health checks executed", d.metrics.ChecksTotal.Load())
	m.u("checks_healthy", "Checks that succeeded", d.metrics.ChecksHealthy.Load())
	m.u("checks_degraded", "Checks that degraded a patient", d.metrics.ChecksDegraded.Load())
	m.u("checks_failed", "Checks that failed a patient", d.metrics.ChecksFailed.Load())
	m.u("state_changes", "Patient state transitions", d.metrics.StateChanges.Load())
	m.u("accelerated_checks", "Checks at the accelerated interval", d.metrics.AcceleratedChecks.Load())
	m.u("manual_degraded", "Manual degradation overrides", d.metrics.ManualDegraded.Load())
	m.u("recoveries", "Patients that recovered", d.metrics.Recoveries.Load())
	m.u("timeouts", "Checks that timed out", d.metrics.Timeouts.Load())
	m.u("panics_recovered", "Checks that panicked", d.metrics.PanicsRecovered.Load())
	m.u("pool_submits", "Checks submitted to the worker pool", d.metrics.PoolSubmits.Load())
	m.u("pool_submit_fails", "Checks that could not be submitted", d.metrics.PoolSubmitFails.Load())
}
