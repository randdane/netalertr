# syntax=docker/dockerfile:1
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev gcc
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --target x86_64-unknown-linux-musl \
 && cp target/x86_64-unknown-linux-musl/release/netalertr /netalertr \
 && install -d -o 10001 -g 10001 /data

FROM scratch
COPY --from=build /netalertr /netalertr
# A new named volume takes this directory's owner.
COPY --from=build --chown=10001:10001 /data /data
ENV PORT=8080 STATE_PATH=/data/state.json
EXPOSE 8080
USER 10001:10001
VOLUME /data
HEALTHCHECK --interval=30s --timeout=3s CMD ["/netalertr", "--healthcheck"]
ENTRYPOINT ["/netalertr"]
