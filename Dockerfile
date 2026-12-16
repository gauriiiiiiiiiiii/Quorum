# The build uses the Go version that the tests run with.
FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/quorum ./cmd/quorum
RUN mkdir /out/data

# One static binary: no shell, no package manager, no root user.
FROM scratch
COPY --from=build /out/quorum /quorum
# A new named volume takes over the owner of the directory it is mounted on.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
VOLUME /data
EXPOSE 7000 8000
ENTRYPOINT ["/quorum"]
