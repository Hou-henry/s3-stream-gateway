# Stage 1: Build Static Go Binary (Zero CGO)
FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/s3-stream-gateway ./cmd/gateway

# Stage 2: Minimal Runtime with FFmpeg
FROM alpine:3.21
RUN apk add --no-cache ffmpeg ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/s3-stream-gateway /app/s3-stream-gateway

ENV LISTEN_ADDR=:8090
ENV DATA_DIR=/app/data
EXPOSE 8090

ENTRYPOINT ["/app/s3-stream-gateway"]
