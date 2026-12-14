FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY web ./web
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/qren ./cmd/server

FROM alpine:3.20
RUN adduser -D -u 10001 qren && mkdir /data && chown qren /data
USER qren
ENV PORT=8080 DB_PATH=/data/qren.db
COPY --from=builder /out/qren /usr/local/bin/qren
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["qren"]
