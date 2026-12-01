# Matches the go directive in go.mod (1.26). The official golang image sets
# GOTOOLCHAIN=local, so an older image cannot build this module at all.
FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Pass build metadata (no .git in the image):
#   docker build --build-arg VERSION=$(git describe --tags --always --dirty) --build-arg COMMIT=$(git rev-parse --short HEAD) .
ARG VERSION=dev
ARG COMMIT=unknown
# BUILD_DATE is optional; when empty the build time (UTC) is used. The server
# uses it for Last-Modified on static files and `pdi version` prints it.
ARG BUILD_DATE=
RUN CGO_ENABLED=0 go build -ldflags="-s -w -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Version=${VERSION} -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Commit=${COMMIT} -X github.com/DojoGenesis/policy-data-infrastructure/internal/version.Date=${BUILD_DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}" -o /pdi ./cmd/pdi

FROM alpine:3.20
# hadolint ignore=DL3018
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -S -H -u 10001 pdi
COPY --from=builder /pdi /usr/local/bin/pdi
USER pdi
EXPOSE 8340
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD wget -q -O /dev/null http://127.0.0.1:8340/health || exit 1
ENTRYPOINT ["pdi"]
CMD ["serve", "--port", "8340"]
