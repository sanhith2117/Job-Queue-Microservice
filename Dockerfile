# Multi-stage Dockerfile for Distributed Job Queue Microservice

# --- Stage 1: Build stage ---
FROM golang:1.22-alpine AS builder

# Install build dependencies (ca-certificates, git if needed)
RUN apk add --no-cache ca-certificates git

WORKDIR /app

# Cache dependencies
COPY go.mod ./
# If go.sum exists, copy it as well
# RUN go mod download

# Copy source code
COPY . .

# Build statically-linked binary without CGO
# Flags: -s -w strips debugging symbols to minimize binary size
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o /bin/jobqueue-server ./cmd/server

# Create a non-root user for security best practices
RUN adduser -D -g '' -u 10001 appuser

# --- Stage 2: Final runtime stage ---
FROM alpine:3.20

# Install runtime ca-certificates
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app

# Copy non-root user from builder
COPY --from=builder /etc/passwd /etc/passwd
COPY --from=builder /etc/group /etc/group

# Copy compiled binary
COPY --from=builder /bin/jobqueue-server /app/jobqueue-server

# Switch to unprivileged non-root user
USER 10001:10001

# Expose microservice HTTP port
EXPOSE 8080

# Configure default container environment
ENV PORT=8080 \
    WORKER_COUNT=4 \
    MAX_RETRIES=3 \
    JOB_TIMEOUT_SECS=30 \
    BASE_BACKOFF_MS=100 \
    LOG_LEVEL=INFO

ENTRYPOINT ["/app/jobqueue-server"]
