package handler

import (
	"job-queue/internal/dto"
	"job-queue/pkg/response"
	"job-queue/store"
	"net/http"

	"time"

	"github.com/gin-gonic/gin"
)

func HealthCheck(ctx *gin.Context) {
	healthResponse := dto.HealthResponse{
		Timestamp: time.Now().Format(time.RFC1123),
		DBStatus:  "up",
	}

	db, err := store.DB.DB()
	if err != nil || db.Ping() != nil {
		healthResponse.DBStatus = "down"
	}

	healthResponse.Message = "All services are up and running."
	response.Success(ctx, http.StatusOK, "Server is up and running.", healthResponse)
}
