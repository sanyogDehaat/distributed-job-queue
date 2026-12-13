package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	JobsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "job_queue_jobs_total",
			Help: "Total jobs processed, by type and outcome.",
		},
		[]string{"job_type", "status"},
	)

	JobDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "job_queue_job_duration_seconds",
			Help:    "Job execution duration in seconds.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5},
		},
		[]string{"job_type"},
	)

	QueueDepth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "job_queue_depth",
			Help: "Current number of jobs in each state.",
		},
		[]string{"status"},
	)
)

func Register() {
	prometheus.MustRegister(JobsTotal, JobDuration, QueueDepth)
}
