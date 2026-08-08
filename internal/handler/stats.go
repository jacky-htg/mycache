package handler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"pendem/internal/engine"
	"pendem/internal/monitoring"
	"runtime"
	"sync/atomic"
	"time"
)

type StatsHandler struct {
	metrics *monitoring.Metrics
	cache   *engine.Cache[string]
}

func NewStatsHandler(metrics *monitoring.Metrics, cache *engine.Cache[string]) *StatsHandler {
	return &StatsHandler{
		metrics: metrics,
		cache:   cache,
	}
}

// Stats returns current metrics snapshot
func (h *StatsHandler) Stats() map[string]interface{} {
	m := h.metrics

	cacheItems := 0
	cacheMemory := int64(0)
	if h.cache != nil {
		cacheItems = h.cache.Size()
		cacheMemory = h.cache.MemoryUsage()
	}

	total := atomic.LoadInt64(&m.TotalCommands)
	hits := atomic.LoadInt64(&m.Hits)
	misses := atomic.LoadInt64(&m.Misses)
	totalHits := hits + misses

	// Calculate hit rate
	hitRate := float64(0)
	if totalHits > 0 {
		hitRate = float64(hits) / float64(totalHits) * 100
	}

	// Calculate average latency
	avgLatency := float64(0)
	if total > 0 {
		avgLatency = float64(atomic.LoadInt64(&m.TotalLatency)) / float64(total)
	}

	return map[string]interface{}{
		"uptime_seconds": int64(time.Since(m.StartTime).Seconds()),

		"connections": map[string]interface{}{
			"active":   atomic.LoadInt32(&m.ActiveConnections),
			"total":    atomic.LoadInt64(&m.TotalConnections),
			"rejected": atomic.LoadInt64(&m.RejectedConnections),
		},

		"cache": map[string]interface{}{
			"hits":      hits,
			"misses":    misses,
			"hit_rate":  hitRate,
			"evictions": atomic.LoadInt64(&m.Evictions),
			"items":     cacheItems,
			"memory_kb": float64(cacheMemory) / 1024,
			"memory_mb": float64(cacheMemory) / 1024 / 1024,
		},

		"commands": map[string]interface{}{
			"total":    total,
			"slow":     atomic.LoadInt64(&m.SlowCommands),
			"per_type": m.GetCommandStats(),
		},

		"performance": map[string]interface{}{
			"avg_latency_ms": avgLatency / 1000,
			"max_latency_ms": float64(atomic.LoadInt64(&m.MaxLatency)) / 1000,
			"qps":            float64(total) / time.Since(m.StartTime).Seconds(),
		},

		"pubsub": map[string]interface{}{
			"subscribers": atomic.LoadInt64(&m.ActiveSubscribers),
			"publishes":   atomic.LoadInt64(&m.TotalPublishes),
		},

		"runtime": map[string]interface{}{
			"goroutines": runtime.NumGoroutine(),
			"go_version": runtime.Version(),
		},
	}
}

func (h *StatsHandler) PrometheusHandler(w http.ResponseWriter, r *http.Request) {
	m := h.metrics
	cacheItems := int64(0)
	cacheMemory := int64(0)
	if h.cache != nil {
		cacheItems = int64(h.cache.Size())
		cacheMemory = int64(h.cache.MemoryUsage())
	}

	// Format: # HELP <metric_name> <description>
	//         # TYPE <metric_name> <type>
	//         <metric_name> <value>

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")

	// Connection metrics
	fmt.Fprintf(w, "# HELP pendem_active_connections Current active connections\n")
	fmt.Fprintf(w, "# TYPE pendem_active_connections gauge\n")
	fmt.Fprintf(w, "pendem_active_connections %d\n", atomic.LoadInt32(&m.ActiveConnections))

	fmt.Fprintf(w, "# HELP pendem_total_connections Total connections since startup\n")
	fmt.Fprintf(w, "# TYPE pendem_total_connections counter\n")
	fmt.Fprintf(w, "pendem_total_connections %d\n", atomic.LoadInt64(&m.TotalConnections))

	fmt.Fprintf(w, "# HELP pendem_rejected_connections Rejected connections\n")
	fmt.Fprintf(w, "# TYPE pendem_rejected_connections counter\n")
	fmt.Fprintf(w, "pendem_rejected_connections %d\n", atomic.LoadInt64(&m.RejectedConnections))

	// Cache metrics
	fmt.Fprintf(w, "# HELP pendem_cache_hits Total cache hits\n")
	fmt.Fprintf(w, "# TYPE pendem_cache_hits counter\n")
	fmt.Fprintf(w, "pendem_cache_hits %d\n", atomic.LoadInt64(&m.Hits))

	fmt.Fprintf(w, "# HELP pendem_cache_misses Total cache misses\n")
	fmt.Fprintf(w, "# TYPE pendem_cache_misses counter\n")
	fmt.Fprintf(w, "pendem_cache_misses %d\n", atomic.LoadInt64(&m.Misses))

	fmt.Fprintf(w, "# HELP pendem_cache_evictions Total evictions\n")
	fmt.Fprintf(w, "# TYPE pendem_cache_evictions counter\n")
	fmt.Fprintf(w, "pendem_cache_evictions %d\n", atomic.LoadInt64(&m.Evictions))

	fmt.Fprintf(w, "# HELP pendem_cache_items Current items in cache\n")
	fmt.Fprintf(w, "# TYPE pendem_cache_items gauge\n")
	fmt.Fprintf(w, "pendem_cache_items %d\n", cacheItems)

	fmt.Fprintf(w, "# HELP pendem_cache_memory_bytes Memory used by cache\n")
	fmt.Fprintf(w, "# TYPE pendem_cache_memory_bytes gauge\n")
	fmt.Fprintf(w, "pendem_cache_memory_bytes %d\n", cacheMemory)

	// Command metrics
	fmt.Fprintf(w, "# HELP pendem_commands_total Total commands processed\n")
	fmt.Fprintf(w, "# TYPE pendem_commands_total counter\n")
	fmt.Fprintf(w, "pendem_commands_total %d\n", atomic.LoadInt64(&m.TotalCommands))

	fmt.Fprintf(w, "# HELP pendem_slow_commands Total slow commands (>100ms)\n")
	fmt.Fprintf(w, "# TYPE pendem_slow_commands counter\n")
	fmt.Fprintf(w, "pendem_slow_commands %d\n", atomic.LoadInt64(&m.SlowCommands))

	// Per-command metrics
	cmdStats := m.GetCommandStatsTyped()
	for cmd, stat := range cmdStats {
		fmt.Fprintf(w, "# HELP pendem_commands_count Total per command\n")
		fmt.Fprintf(w, "# TYPE pendem_commands_count counter\n")
		fmt.Fprintf(w, "pendem_commands_count{command=\"%s\"} %d\n", cmd, stat.Count)

		fmt.Fprintf(w, "# HELP pendem_command_avg_latency_ms Average latency per command\n")
		fmt.Fprintf(w, "# TYPE pendem_command_avg_latency_ms gauge\n")
		fmt.Fprintf(w, "pendem_command_avg_latency_ms{command=\"%s\"} %f\n", cmd, stat.AvgLatency/1000)
	}

	// Performance metrics
	total := atomic.LoadInt64(&m.TotalCommands)
	avgLatency := float64(0)
	if total > 0 {
		avgLatency = float64(atomic.LoadInt64(&m.TotalLatency)) / float64(total)
	}

	fmt.Fprintf(w, "# HELP pendem_avg_latency_ms Average latency\n")
	fmt.Fprintf(w, "# TYPE pendem_avg_latency_ms gauge\n")
	fmt.Fprintf(w, "pendem_avg_latency_ms %f\n", avgLatency/1000)

	fmt.Fprintf(w, "# HELP pendem_max_latency_ms Maximum latency\n")
	fmt.Fprintf(w, "# TYPE pendem_max_latency_ms gauge\n")
	fmt.Fprintf(w, "pendem_max_latency_ms %f\n", float64(atomic.LoadInt64(&m.MaxLatency))/1000)

	// Runtime metrics
	fmt.Fprintf(w, "# HELP pendem_goroutines Current goroutines\n")
	fmt.Fprintf(w, "# TYPE pendem_goroutines gauge\n")
	fmt.Fprintf(w, "pendem_goroutines %d\n", runtime.NumGoroutine())

	// Pub/Sub metrics
	fmt.Fprintf(w, "# HELP pendem_pubsub_subscribers Active subscribers\n")
	fmt.Fprintf(w, "# TYPE pendem_pubsub_subscribers gauge\n")
	fmt.Fprintf(w, "pendem_pubsub_subscribers %d\n", atomic.LoadInt64(&m.ActiveSubscribers))

	fmt.Fprintf(w, "# HELP pendem_pubsub_publishes Total publishes\n")
	fmt.Fprintf(w, "# TYPE pendem_pubsub_publishes counter\n")
	fmt.Fprintf(w, "pendem_pubsub_publishes %d\n", atomic.LoadInt64(&m.TotalPublishes))
}

func (h *StatsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	stats := h.Stats()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// Health check endpoint
func (h *StatsHandler) Health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status":  "ok",
		"version": "1.0.0",
	})
}
