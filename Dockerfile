ARG build_image=84codes/crystal:1.22.2-ubuntu-24.04
ARG base_image=ubuntu:24.04

# Base layer
FROM $build_image AS base
RUN apt-get update && apt-get install -y liblz4-dev dpkg-dev
WORKDIR /usr/src/lavinmq
COPY shard.yml shard.lock .
RUN shards install --production
COPY Makefile .
COPY packaging/libgc packaging/libgc
RUN make ext/libgc.a
COPY ./static ./static
COPY ./views ./views
COPY ./src ./src

# Run specs on build platform
FROM base AS spec
RUN apt-get install -y etcd-server
COPY ./spec ./spec
ARG spec_args="--order random"
RUN CRYSTAL_LIBRARY_PATH=$PWD/ext:$(crystal env CRYSTAL_LIBRARY_PATH) crystal spec -Dpatched_libgc ${spec_args}

# Lint in another layer
FROM base AS lint
RUN shards install # install ameba only in this layer
COPY .ameba.yml .
RUN bin/ameba
RUN crystal tool format --check

# Build
FROM base AS builder
RUN make js lib
ARG MAKEFLAGS=-j2
RUN make all

# Resulting image with minimal layers
FROM $base_image
RUN apt-get update && \
    apt-get install -y libssl3t64 ca-certificates liblz4-1 && \
    rm -rf /var/lib/apt/lists/* /var/cache/debconf/* /var/log/*
COPY --from=builder /usr/src/lavinmq/bin/* /usr/bin/
EXPOSE 5672 15672
VOLUME /var/lib/lavinmq
WORKDIR /var/lib/lavinmq
ENV GC_UNMAP_THRESHOLD=1
ENV CRYSTAL_LOAD_DEBUG_INFO=1
HEALTHCHECK CMD ["/usr/bin/lavinmqctl", "status"]
ENTRYPOINT ["/usr/bin/lavinmq", "-b", "0.0.0.0", "--default-user-only-loopback=false"]
