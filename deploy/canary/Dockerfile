# [E139] The venue API drift canary (`dradis-canary`), one binary per venue,
# in its own small image. It is never the engine image and never runs the
# engine: the build context is src/, Cargo.toml, Cargo.lock and this folder,
# with no .env or engine config (src/config.rs comes from the conservative
# example, which the canary does not read).
#
#   docker build -f deploy/canary/Dockerfile --build-arg CARGO_BUILD_JOBS=1 -t dradis-canary:<sha> .
#   docker run --rm -v /opt/dradis/canary/canary.env:/run/canary.env:ro dradis-canary:<sha>
FROM rust:1.91-alpine AS builder
RUN apk add --no-cache build-base musl-dev pkgconfig openssl-dev openssl-libs-static perl make zlib-dev
RUN rustup target add x86_64-unknown-linux-musl
WORKDIR /app
# See the engine Dockerfile (B118, B122): unset by default, pass 1 on a small box.
ARG CARGO_BUILD_JOBS
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cp src/config.conservative.rs.example src/config.rs
RUN set -eux; \
    mkdir -p /out; \
    for v in intl kalshi us; do \
        case "$v" in \
            intl)   flags="--features canary" ;; \
            kalshi) flags="--no-default-features --features kalshi,canary" ;; \
            us)     flags="--no-default-features --features us_retail,canary" ;; \
        esac; \
        echo "── building canary: $v ──"; \
        cargo build --release --target x86_64-unknown-linux-musl --bin dradis-canary $flags ${CARGO_BUILD_JOBS:+-j $CARGO_BUILD_JOBS}; \
        strip target/x86_64-unknown-linux-musl/release/dradis-canary; \
        cp target/x86_64-unknown-linux-musl/release/dradis-canary "/out/dradis-canary-$v"; \
    done; \
    rm -rf target /usr/local/cargo/registry /usr/local/cargo/git

FROM alpine:latest
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /canary
COPY --from=builder /out/ ./
COPY deploy/canary/run.sh ./run.sh
RUN chmod +x ./run.sh ./dradis-canary-*
ENTRYPOINT ["/canary/run.sh"]
