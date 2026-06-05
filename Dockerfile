# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.24-alpine AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
    go build -trimpath -ldflags="-s -w" -o /out/kube-pulse ./cmd/kube-pulse

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /out/kube-pulse /kube-pulse
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/kube-pulse"]
