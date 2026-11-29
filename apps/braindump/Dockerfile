# syntax=docker/dockerfile:1
# BrainDump companion: no database, model, credentials or memory data in the image.
# Build only from the isolated allowlisted context produced by deploy/k3s/braindump.py.
FROM --platform=linux/amd64 rust:1.100.0-trixie@sha256:1e626a07e55b67d7fe19de7a590519e0cf4b75cf3788b058fa75cf4d599d9b5a AS builder
RUN rustc --version | grep '^rustc 1.100.0 '
ENV CARGO_BUILD_JOBS=2
WORKDIR /source
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY static ./static
# Static assets are compiled into the binary with include_str!/include_bytes!.
RUN cargo build --release --locked -j 2 \
 && install -D -m 0555 target/release/braindump /runtime/usr/local/bin/braindump \
 && ! ldd target/release/braindump | grep -q 'not found'

FROM --platform=linux/amd64 debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d
RUN groupadd --system --gid 10001 braindump \
&& useradd --system --uid 10001 --gid 10001 --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin braindump
# reqwest/rustls builds its trust store at startup; without the system CA bundle the companion exits before serving.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /runtime/usr/local/bin/braindump /usr/local/bin/braindump
USER 10001:10001
ENV BRAINDUMP_BIND=0.0.0.0:8080
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/braindump"]
