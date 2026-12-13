FROM golang:1.27-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o job-queue .

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/job-queue .
EXPOSE 8001
CMD ["./job-queue"]
