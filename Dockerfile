# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/agent ./cmd/agent

FROM gcr.io/distroless/static-debian12:nonroot AS agent
COPY --from=builder /out/agent /agent
USER nonroot:nonroot
ENTRYPOINT ["/agent"]

# Default target builds the gateway image.
FROM gcr.io/distroless/static-debian12:nonroot AS gateway
COPY --from=builder /out/gateway /gateway
EXPOSE 8080 9000
USER nonroot:nonroot
ENTRYPOINT ["/gateway"]
