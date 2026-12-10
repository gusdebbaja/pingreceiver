# Image of the pilot agent for Kubernetes. Build from the repository root:
#
#   docker buildx build -f distribution/kubernetes/Dockerfile \
#     --platform linux/amd64,linux/arm64 -t otelcol-connectiongraph .
#
# ocb runs on the build platform and cross-compiles for the target.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS
ARG TARGETARCH
RUN go install go.opentelemetry.io/collector/cmd/builder@v0.166.0
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH builder --config distribution/builder-config.yaml

FROM gcr.io/distroless/static-debian12
COPY --from=build /src/_build/otelcol-connectiongraph /otelcol-connectiongraph
ENTRYPOINT ["/otelcol-connectiongraph"]
