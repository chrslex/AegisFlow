FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/server

FROM alpine:3.21
RUN addgroup -S aegis && adduser -S -G aegis aegis
COPY --from=build /out/gateway /usr/local/bin/gateway
USER aegis
EXPOSE 8080
ENTRYPOINT ["gateway"]
