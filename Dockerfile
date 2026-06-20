# --- Build stage ---
FROM rust:1.86-bookworm AS builder

RUN apt-get update && apt-get install -y \
    fuse3 libfuse3-dev pkg-config protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . .

RUN cargo build --workspace --release

# --- Runtime stage ---
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    fuse3 libfuse3-3 ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/afs-controller /usr/local/bin/
COPY --from=builder /app/target/release/afs-fuse       /usr/local/bin/
COPY --from=builder /app/target/release/afs            /usr/local/bin/

ENTRYPOINT ["/usr/bin/tini", "--"]
