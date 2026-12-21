FROM golang:1.25.7-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal/ internal/
COPY cmd/stream/ cmd/stream/
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags="-s -w" -o /stream ./cmd/stream

FROM scratch
COPY LICENSE /LICENSE
COPY docs/third-party-notices.txt /THIRD-PARTY-NOTICES.txt
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /stream /stream
USER 65532:65532
ENTRYPOINT ["/stream"]
CMD ["worker"]
