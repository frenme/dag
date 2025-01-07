FROM golang:1.23-alpine AS builder

WORKDIR /build

RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o goflowd ./cmd/goflowd

FROM alpine:latest

RUN apk --no-cache add ca-certificates curl jq bash
WORKDIR /app

COPY --from=builder /build/goflowd .
COPY examples/ ./examples/
COPY webui/ ./webui/

EXPOSE 8080

CMD ["./goflowd"]