FROM rust:1.83-slim AS builder
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 10001 runner && mkdir -p /workspace && chown runner:runner /workspace
USER runner
WORKDIR /workspace
COPY --from=builder /app/target/release/cloud-chip /usr/local/bin/cloud-chip
EXPOSE 8080
ENV PORT=8080
ENV WORKSPACE_DIR=/workspace
CMD ["cloud-chip"]
