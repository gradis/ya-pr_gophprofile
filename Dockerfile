FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/ ./cmd/...
FROM alpine:3.23
COPY --from=build /bin/server /bin/worker /
COPY web /web
USER 65532
CMD ["/server"]
