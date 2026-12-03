FROM golang:1.24.2-alpine3.21 AS build
WORKDIR /src
COPY packages/contracts packages/contracts
COPY services/simulation/log-indexer services/simulation/log-indexer
WORKDIR /src/services/simulation/log-indexer
RUN go mod download
RUN CGO_ENABLED=0 go build -trimpath -o /service .
FROM alpine:3.21.3
RUN apk add --no-cache ca-certificates
COPY --from=build /service /service
ENTRYPOINT ["/service"]
