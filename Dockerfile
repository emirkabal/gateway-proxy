# I will only support x86_64 hosts because this allows for best hardware optimizations.
# Compiling a Dockerfile for aarch64 should work but I won't support it myself.
ARG TARGET_CPU="haswell"

FROM docker.io/library/alpine:edge AS builder
ARG TARGET_CPU
ENV RUST_TARGET "x86_64-unknown-linux-musl"
ENV RUSTFLAGS "-Lnative=/usr/lib -C target-cpu=${TARGET_CPU}"

RUN apk upgrade && \
    apk add curl gcc g++ musl-dev cmake make && \
    curl -sSf https://sh.rustup.rs | sh -s -- --profile minimal --component rust-src --default-toolchain nightly -y

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo/

RUN mkdir src/
RUN echo 'fn main() {}' > ./src/main.rs
RUN source $HOME/.cargo/env && \
    if [ "$TARGET_CPU" == 'x86-64' ]; then \
        cargo build --release --target="$RUST_TARGET" --no-default-features --features no-simd; \
    else \
        cargo build --release --target="$RUST_TARGET"; \
    fi

RUN rm -rf target/$RUST_TARGET/release/deps/gateway_proxy* target/$RUST_TARGET/release/.fingerprint/gateway-proxy-*
COPY ./src ./src
# Cargo decides by file times, and the copied sources can be older than the placeholder main.rs
# built above (a checkout keeps its own times), which would ship that empty `fn main() {}`.
RUN find src -type f -exec touch {} +

RUN source $HOME/.cargo/env && \
    if [ "$TARGET_CPU" == 'x86-64' ]; then \
        cargo build --release --target="$RUST_TARGET" --no-default-features --features no-simd; \
    else \
        cargo build --release --target="$RUST_TARGET"; \
    fi && \
    cp target/$RUST_TARGET/release/gateway-proxy /gateway-proxy && \
    strip /gateway-proxy

FROM scratch

COPY --from=builder /gateway-proxy /gateway-proxy

CMD ["./gateway-proxy"]
