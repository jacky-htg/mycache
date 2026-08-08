package monitoring

import (
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	// Connection metrics
	ActiveConnections   int32
	TotalConnections    int64
	RejectedConnections int64

	// Command metrics
	TotalCommands   int64
	CommandsPerType map[string]int64
	SlowCommands    int64
	CommandLatency  map[string]int64 // Total latency per command

	// Cache metrics
	Hits      int64
	Misses    int64
	Evictions int64

	// Performance metrics
	TotalLatency int64 // microseconds
	MaxLatency   int64
	AvgLatency   int64

	// Pub/Sub metrics
	TotalSubscriptions int64
	ActiveSubscribers  int64
	TotalPublishes     int64

	StartTime time.Time

	mu sync.RWMutex
}

func NewMetrics() *Metrics {
	return &Metrics{
		CommandsPerType: make(map[string]int64),
		CommandLatency:  make(map[string]int64),
		StartTime:       time.Now(),
	}
}

// RecordCommand records a command execution
func (m *Metrics) RecordCommand(cmd string, latency time.Duration) {
	atomic.AddInt64(&m.TotalCommands, 1)

	// Per command count
	m.mu.Lock()
	m.CommandsPerType[cmd]++
	m.mu.Unlock()

	// Latency in microseconds
	micros := latency.Microseconds()
	atomic.AddInt64(&m.TotalLatency, micros)

	// Per command latency
	m.mu.Lock()
	m.CommandLatency[cmd] += micros
	m.mu.Unlock()

	// Update max latency
	for {
		current := atomic.LoadInt64(&m.MaxLatency)
		if micros <= current {
			break
		}
		if atomic.CompareAndSwapInt64(&m.MaxLatency, current, micros) {
			break
		}
	}

	// Slow command (> 100ms)
	if latency > 100*time.Millisecond {
		atomic.AddInt64(&m.SlowCommands, 1)
	}
}

func (m *Metrics) RecordHit() {
	atomic.AddInt64(&m.Hits, 1)
}

func (m *Metrics) RecordMiss() {
	atomic.AddInt64(&m.Misses, 1)
}

func (m *Metrics) RecordEviction() {
	atomic.AddInt64(&m.Evictions, 1)
}

func (m *Metrics) RecordConnection() {
	atomic.AddInt64(&m.TotalConnections, 1)
	atomic.AddInt32(&m.ActiveConnections, 1)
}

func (m *Metrics) RecordDisconnection() {
	atomic.AddInt32(&m.ActiveConnections, -1)
}

func (m *Metrics) RecordRejected() {
	atomic.AddInt64(&m.RejectedConnections, 1)
}

func (m *Metrics) RecordPublish() {
	atomic.AddInt64(&m.TotalPublishes, 1)
}

func (m *Metrics) RecordSubscribe() {
	atomic.AddInt64(&m.TotalSubscriptions, 1)
	atomic.AddInt64(&m.ActiveSubscribers, 1)
}

func (m *Metrics) RecordUnsubscribe() {
	atomic.AddInt64(&m.ActiveSubscribers, -1)
}

func (m *Metrics) GetCommandStats() map[string]interface{} {
	m.mu.RLock()
	commands := make(map[string]interface{})
	for cmd, count := range m.CommandsPerType {
		avgCmdLatency := float64(0)
		if count > 0 {
			avgCmdLatency = float64(m.CommandLatency[cmd]) / float64(count)
		}
		commands[cmd] = map[string]interface{}{
			"count":  count,
			"avg_ms": avgCmdLatency / 1000,
		}
	}
	m.mu.RUnlock()
	return commands
}

type CommandStat struct {
	Count      int64
	AvgLatency float64 // dalam microseconds
}

func (m *Metrics) GetCommandStatsTyped() map[string]CommandStat {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string]CommandStat, len(m.CommandsPerType))
	for cmd, count := range m.CommandsPerType {
		avgLatency := float64(0)
		if count > 0 {
			avgLatency = float64(m.CommandLatency[cmd]) / float64(count)
		}
		result[cmd] = CommandStat{
			Count:      count,
			AvgLatency: avgLatency, // microseconds
		}
	}
	return result
}
