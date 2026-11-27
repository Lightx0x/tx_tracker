# ---- stage 1: build ----
FROM rust:1-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release

# ---- stage 2: run ----
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/tx_tracker /usr/local/bin/tx_tracker
ENV BIND_ADDR=0.0.0.0:3000
EXPOSE 3000
CMD ["tx_tracker"]
