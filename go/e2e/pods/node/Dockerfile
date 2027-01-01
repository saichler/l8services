# Built by "kindctl test" from the e2e directory. l8services and l8bus come from
# local checkouts, the other layer8 modules from GitHub.
FROM golang:1.27-alpine AS build
RUN apk add --no-cache git
COPY --from=l8bus go/overlay /src/l8bus/go/overlay
COPY --from=l8services go/services /src/l8services/go/services
COPY --from=l8services go/tests /src/l8services/go/tests
COPY --from=l8services go/e2e/pods /src/l8services/go/e2e/pods
ENV CGO_ENABLED=0 GOPROXY=https://proxy.golang.org,direct GOPRIVATE=github.com/saichler
WORKDIR /src/l8bus
RUN go mod init github.com/saichler/l8bus && go mod edit -replace github.com/saichler/l8services=../l8services
WORKDIR /src/l8services
RUN --mount=type=cache,target=/go/pkg/mod go mod init github.com/saichler/l8services \
 && go mod edit -replace github.com/saichler/l8bus=../l8bus \
 && (cd ../l8bus && go mod tidy) \
 && go mod tidy
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -o /out/node ./go/e2e/pods/node
# The unit tests that need no network of their own run in a pod, as they are
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go test -c -o /out/tests.test ./go/tests \
 && go test -c -o /out/manager.test ./go/services/manager

FROM alpine
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/node"]
