# Constrói o pay-ledger-ms. A imagem não é publicada.
FROM rust:1.97.0-slim-bookworm@sha256:6d220bf85c74e842a79da63997af8d2e74455c0b8847d8bb3a5888572334991d AS build
# tonic-prost-build precisa do protoc: release fixado, conferido pelo sha256.
ARG PROTOC_VERSION=33.2
ARG PROTOC_SHA256=b24b53f87c151bfd48b112fe4c3a6e6574e5198874f38036aff41df3456b8caf
RUN apt-get update && apt-get install --yes --no-install-recommends curl unzip && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL -o /tmp/protoc.zip "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-x86_64.zip" \
    && echo "${PROTOC_SHA256}  /tmp/protoc.zip" | sha256sum -c - \
    && unzip -q /tmp/protoc.zip -d /usr/local bin/protoc && rm /tmp/protoc.zip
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
