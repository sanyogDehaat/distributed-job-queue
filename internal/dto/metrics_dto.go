package dto

type MetricsResponse struct {
	Pending           int64   `json:"pending"`
	Running           int64   `json:"running"`
	Completed         int64   `json:"completed"`
	Failed            int64   `json:"failed"`
	Dead              int64   `json:"dead"`
	AvgQueueLatencyMs float64 `json:"avg_queue_latency_ms"` // avg time a job spends in pending before a worker claims it
}
