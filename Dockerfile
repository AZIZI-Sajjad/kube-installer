# Étape 1 : binaire Rust compilé sur Alpine (musl)
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY static ./static
RUN cargo build --release

# Étape 2 : image d'exécution minimale
FROM alpine:3.20
RUN apk add --no-cache openssh-client-default sshpass

COPY --from=build /src/target/release/kube-installer /usr/local/bin/kube-installer
COPY scripts/install-k8s.sh /opt/kube-installer/scripts/install-k8s.sh
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 755 /usr/local/bin/entrypoint.sh

ENV KEY_PATH=/root/.ssh/k8s_lab \
    SCRIPT_PATH=/opt/kube-installer/scripts/install-k8s.sh \
    LISTEN=0.0.0.0:8080

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
