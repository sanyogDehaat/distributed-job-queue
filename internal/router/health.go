package router

import (
	handler "job-queue/internal/controller"

	"github.com/gin-gonic/gin"
)

func registerHealthCheckRoutes(router *gin.Engine) {
	health := router.Group("/health")
	{
		health.GET("", handler.HealthCheck)
	}
}
