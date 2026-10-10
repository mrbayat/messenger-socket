FROM registry.hamdocker.ir/matfa/docker-images/golang:1.25.0 AS builder

RUN apt-get update && apt-get install -y git ca-certificates tzdata && rm -rf /var/lib/apt/lists/*

WORKDIR /app

ENV GOPROXY=https://mirror.abrha.net/repository/go/,direct

COPY go.mod go.sum ./
COPY third_party ./third_party

RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-w -s -extldflags '-static'" \
    -a -installsuffix cgo \
    -o socket-gateway-service \
    ./cmd/gateway

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-w -s -extldflags '-static'" \
    -a -installsuffix cgo \
    -o configcheck \
    ./cmd/configcheck

FROM registry.hamdocker.ir/matfa/docker-images/alpine:3.20-tools

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

WORKDIR /app

COPY --from=builder /app/socket-gateway-service .
COPY --from=builder /app/configcheck .
COPY --from=builder /app/config ./config
RUN rm -f ./config/config.local.yaml

EXPOSE 80

CMD ["./socket-gateway-service"]
