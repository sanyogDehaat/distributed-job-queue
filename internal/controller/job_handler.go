package handler

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"job-queue/internal/dto"
	apperrors "job-queue/errors"
	"job-queue/model"
	"job-queue/pkg/response"
)

// Repository is the interface the job handler needs from the database layer.
// Only the methods the HTTP layer actually uses.
type Repository interface {
	CreateJob(ctx context.Context, req *dto.SubmitJobRequest) (*model.Job, error)
	GetJob(ctx context.Context, id string) (*model.Job, error)
	ListJobs(ctx context.Context, status *model.JobStatus, limit, offset int) ([]*model.Job, error)
	CancelJob(ctx context.Context, id string) error
	GetMetrics(ctx context.Context) (*dto.MetricsResponse, error)
}

type JobHandler struct {
	repo Repository
}

func NewJobHandler(repo Repository) *JobHandler {
	return &JobHandler{repo: repo}
}

func (h *JobHandler) SubmitJob(c *gin.Context) {
	var req dto.SubmitJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, http.StatusBadRequest, "Invalid request.", err.Error())
		return
	}

	job, err := h.repo.CreateJob(c.Request.Context(), &req)
	if err != nil {
		if errors.Is(err, apperrors.ErrDuplicateIdempotencyKey) {
			response.Error(c, http.StatusConflict, "Duplicate job.", err.Error())
			return
		}
		response.Error(c, http.StatusInternalServerError, "Failed to submit job.", err.Error())
		return
	}

	response.Success(c, http.StatusAccepted, "Job submitted successfully.", dto.SubmitJobResponse{
		ID:        job.ID,
		Status:    string(job.Status),
		CreatedAt: job.CreatedAt,
	})
}

func (h *JobHandler) GetJob(c *gin.Context) {
	id := c.Param("id")

	job, err := h.repo.GetJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, apperrors.ErrJobNotFound) {
			response.Error(c, http.StatusNotFound, "Job not found.", err.Error())
			return
		}
		response.Error(c, http.StatusInternalServerError, "Failed to fetch job.", err.Error())
		return
	}

	response.Success(c, http.StatusOK, "Job fetched successfully.", job)
}

func (h *JobHandler) ListJobs(c *gin.Context) {
	var status *model.JobStatus
	if s := c.Query("status"); s != "" {
		js := model.JobStatus(s)
		status = &js
	}

	limit, err := strconv.Atoi(c.DefaultQuery("limit", "20"))
	if err != nil || limit <= 0 || limit > 100 {
		limit = 20
	}

	offset, err := strconv.Atoi(c.DefaultQuery("offset", "0"))
	if err != nil || offset < 0 {
		offset = 0
	}

	jobs, err := h.repo.ListJobs(c.Request.Context(), status, limit, offset)
	if err != nil {
		response.Error(c, http.StatusInternalServerError, "Failed to fetch jobs.", err.Error())
		return
	}

	response.Success(c, http.StatusOK, "Jobs fetched successfully.", jobs)
}

func (h *JobHandler) CancelJob(c *gin.Context) {
	id := c.Param("id")

	if err := h.repo.CancelJob(c.Request.Context(), id); err != nil {
		if errors.Is(err, apperrors.ErrJobNotFound) {
			response.Error(c, http.StatusNotFound, "Job not found.", err.Error())
			return
		}
		if errors.Is(err, apperrors.ErrJobNotCancellable) {
			response.Error(c, http.StatusConflict, "Cannot cancel job.", err.Error())
			return
		}
		response.Error(c, http.StatusInternalServerError, "Failed to cancel job.", err.Error())
		return
	}

	response.Success(c, http.StatusOK, "Job cancelled successfully.", nil)
}

func (h *JobHandler) GetMetrics(c *gin.Context) {
	metrics, err := h.repo.GetMetrics(c.Request.Context())
	if err != nil {
		response.Error(c, http.StatusInternalServerError, "Failed to fetch metrics.", err.Error())
		return
	}

	response.Success(c, http.StatusOK, "Metrics fetched successfully.", metrics)
}
