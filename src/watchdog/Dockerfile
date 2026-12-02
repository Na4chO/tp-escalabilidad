FROM golang:1.24-alpine3.23 AS builder

RUN mkdir -p /build
WORKDIR /build

COPY go.mod go.sum ./
COPY common ./common
COPY watchdog ./watchdog

RUN CGO_ENABLED=0 GOOS=linux go build -o bin/watchdog ./watchdog

FROM alpine:3.20
RUN apk add --no-cache docker-cli
COPY --from=builder /build/bin/watchdog /watchdog
ENTRYPOINT ["/watchdog"]
