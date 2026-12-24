# syntax=docker/dockerfile:1

# Build stage. The server has no dependencies beyond the standard library, so
# there is no module download step to cache - copying the source and building
# is the whole job.
FROM golang:1.27.5 AS build
WORKDIR /src
COPY . .
ARG VERSION=""
# CGO off gives a static binary that needs nothing from the runtime image -
# no libc, no shell. -trimpath keeps this machine's paths out of the binary.
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/metricflow .
# The snapshot directory, made here because the runtime image has no shell to
# make it with. It must belong to the user the server runs as: a directory
# Docker creates for VOLUME is root's, and the server could not write a
# snapshot into it.
RUN mkdir -p /out/data

# Runtime stage: CA certificates, tzdata and an unprivileged user, and nothing
# else - no shell or package manager for an attacker to use. MetricFlow makes
# no outbound calls, so even the certificates go unused.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/metricflow /metricflow
COPY --from=build --chown=nonroot:nonroot /out/data /data

# Snapshots are off unless METRICFLOW_SNAPSHOT is set. Mount a volume here and
# point it at a file inside to keep aggregates across restarts:
#   docker run -v mf-data:/data -e METRICFLOW_SNAPSHOT=/data/snap.bin ...
VOLUME /data

EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/metricflow"]
