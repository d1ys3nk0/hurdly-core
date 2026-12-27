FROM golang:1.26.12 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -tags with_quic,with_utls -ldflags "-X main.version=${VERSION}" -o /hurdly ./cmd/hurdly

FROM --platform=$BUILDPLATFORM golang:1.26.12 AS certs
FROM scratch AS runtime
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/d1ys3nk0/hurdly-core" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY examples/docker-gateway.json /etc/hurdly/gateway.json
USER 65532:65532
WORKDIR /
ENTRYPOINT ["/hurdly"]
CMD ["run", "/etc/hurdly/gateway.json"]

FROM runtime AS release
ARG TARGETARCH
COPY ${TARGETARCH}/ /

FROM runtime AS default
COPY --from=build /hurdly /hurdly
