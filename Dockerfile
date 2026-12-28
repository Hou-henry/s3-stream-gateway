# Stage 1: Build Static Go Binary (Zero CGO)
FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/s3-stream-gateway ./cmd/gateway

# Stage 2: Minimal Non-Root Runtime with FFmpeg
FROM alpine:3.21
RUN apk add --no-cache ffmpeg ca-certificates tzdata \
 && addgroup -S app \
 && adduser -S -G app -h /app app \
 && mkdir -p /app/data \
 && chown -R app:app /app

WORKDIR /app
COPY --from=builder --chown=app:app /out/s3-stream-gateway /app/s3-stream-gateway

USER app
ENV LISTEN_ADDR=:8090
ENV DATA_DIR=/app/data
EXPOSE 8090

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8090/api/health >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/app/s3-stream-gateway"]
