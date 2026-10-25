package router

import (
	"github.com/gin-gonic/gin"
	handler "job-queue/internal/controller"
)

func SetupRouter(jobHandler *handler.JobHandler) *gin.Engine {
	r := gin.Default()

	v1 := r.Group("/api/v1")
	{
		v1.POST("/jobs", jobHandler.SubmitJob)
		v1.GET("/jobs", jobHandler.ListJobs)
		v1.GET("/jobs/:id", jobHandler.GetJob)
		v1.DELETE("/jobs/:id", jobHandler.CancelJob)
		v1.GET("/metrics", jobHandler.GetMetrics)
	}

	registerHealthCheckRoutes(r)

	return r
}
