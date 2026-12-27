# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

# Cache Go modules first
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/go-redis-lite ./cmd/server

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -u 10001 redisuser

WORKDIR /data
COPY --from=builder /out/go-redis-lite /usr/local/bin/go-redis-lite

USER redisuser
EXPOSE 6379

ENTRYPOINT ["go-redis-lite"]
