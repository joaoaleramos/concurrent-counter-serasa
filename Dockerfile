# syntax=docker/dockerfile:1.7

# ---- Build stage ----------------------------------------------------------
FROM golang:1.25-alpine AS build

WORKDIR /src

# Cache module downloads on go.mod / go.sum (none yet — stdlib only).
COPY go.mod ./
RUN go mod download

# Source.
COPY . .

# Static build: no CGO, stripped, trimpath for reproducibility.
ENV CGO_ENABLED=0 GOOS=linux
RUN go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/demo \
    ./cmd/demo

# ---- Runtime stage --------------------------------------------------------
# distroless/static gives us a tiny image without a shell or libc, just
# what a static Go binary needs. The :nonroot tag runs as UID 65532.
FROM gcr.io/distroless/static:nonroot

COPY --from=build /out/demo /demo

USER nonroot:nonroot
ENTRYPOINT ["/demo"]
