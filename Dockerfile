# ---- build stage ----
FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY go.mod .
COPY go.sum .
RUN go mod download

COPY . .

RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o /provisioner-service ./cmd/main

# ---- runtime stage ----
FROM alpine:3.20

RUN adduser -D -u 10001 appuser
WORKDIR /app

COPY --from=builder /provisioner-service /app/provisioner-service

USER appuser

EXPOSE 8080

ENTRYPOINT ["/app/provisioner-service"]
