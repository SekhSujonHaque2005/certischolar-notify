FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY cmd ./cmd
COPY internal ./internal
COPY providers ./providers
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-w -s" -o /certischolar-notifications ./cmd/server

FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /certischolar-notifications /certischolar-notifications
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["/certischolar-notifications"]
