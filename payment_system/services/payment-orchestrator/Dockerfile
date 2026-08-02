# ── Stage 1: Build ────────────────────────────────────────────────────────────
FROM golang:1.22-alpine AS builder

# Install build tools
RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /app

# Copy go.mod first for layer caching
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build static binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-w -s -extldflags=-static" \
    -o /bin/server ./cmd/server

# ── Stage 2: Runtime (distroless — minimal attack surface) ───────────────────
FROM gcr.io/distroless/static-debian12:nonroot

# Copy CA certs (needed for TLS to external services)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

# Copy binary
COPY --from=builder /bin/server /server

# Non-root user (uid 65532 = nonroot in distroless)
USER 65532:65532

EXPOSE 9001 9101

ENTRYPOINT ["/server"]
