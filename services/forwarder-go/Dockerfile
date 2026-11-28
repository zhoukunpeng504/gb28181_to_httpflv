FROM golang:1.22-bookworm AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /forwarder .

FROM debian:bookworm-slim
COPY --from=builder /forwarder /usr/local/bin/forwarder
USER 65532:65532
EXPOSE 8019
ENTRYPOINT ["/usr/local/bin/forwarder"]
