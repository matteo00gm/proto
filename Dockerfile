# stage 1: builder
FROM golang:1.25-alpine AS builder

RUN apk add --no-cache git

WORKDIR /app

# cache dependencies
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# define which service to compile in the compose (server, processor, loadgen)
ARG SERVICE
# CGO_ENABLED=0 creates a static binary
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/app ./cmd/${SERVICE}

# stage 2: run
FROM alpine:latest

# install certificates for HTTPS/SSL
RUN apk --no-cache add ca-certificates

WORKDIR /root/

# copy the binary
COPY --from=builder /bin/app .

CMD ["./app"]