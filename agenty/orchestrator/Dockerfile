FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY api/ ./api/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 go build -trimpath -o /out/coordinator .

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/coordinator /usr/local/bin/coordinator
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/coordinator"]
