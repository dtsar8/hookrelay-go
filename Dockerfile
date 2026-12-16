FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /hookrelay .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D -H hookrelay
COPY --from=builder /hookrelay /usr/local/bin/hookrelay
USER hookrelay
EXPOSE 8080
ENTRYPOINT ["hookrelay"]
