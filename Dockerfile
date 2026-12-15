# Constrói o pay-ledger-ms. A imagem não é publicada.
FROM rust:1.97.0-slim-bookworm@sha256:6d220bf85c74e842a79da63997af8d2e74455c0b8847d8bb3a5888572334991d AS build
# tonic-prost-build precisa do protoc.
RUN apt-get update && apt-get install --yes --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# As consultas já conferidas ficam em .sqlx/: o build não precisa de banco.
ENV SQLX_OFFLINE=true
# A toolchain da imagem já é a 1.97.0; sem isto o rust-toolchain.toml baixaria clippy e rustfmt.
ENV RUSTUP_TOOLCHAIN=1.97.0
RUN cargo build --release --locked

# glibc do bookworm, sem shell e sem root.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /src/target/release/pay-ledger-ms /pay-ledger-ms
EXPOSE 50051
ENTRYPOINT ["/pay-ledger-ms"]
