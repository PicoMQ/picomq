# syntax=docker/dockerfile:1
FROM amazonlinux:2023 AS build
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN dnf install -y -q gcc gcc-c++ make cmake perl git \
        libcurl-devel zlib-devel openssl-devel cyrus-sasl-devel sqlite-devel \
 && dnf clean all
RUN curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none
ENV PATH=/root/.cargo/bin:$PATH

WORKDIR /src
COPY rust-toolchain.toml .
RUN rustup toolchain install

COPY . .
RUN mkdir -p picomq/pico-http/_console \
 && cargo build --locked --release -p picomq-cli \
 && cargo test --locked --release -p picomq-runtime --test chaos --no-run 2>&1 \
    | grep -o 'target/release/deps/chaos-[0-9a-f]*' | head -1 | xargs -I{} cp {} /src/chaos \
 && cp target/release/pico /src/pico

FROM amazonlinux:2023
RUN dnf install -y -q awscli-2 python3 procps-ng cyrus-sasl-lib sqlite-libs \
 && dnf clean all

COPY --from=build /src/pico /usr/local/bin/pico
COPY --from=build /src/chaos /usr/local/bin/chaos
COPY harness/terraform/aws/faults.sh /usr/local/bin/faults.sh
COPY harness/verify/checks/checks.sh /usr/local/bin/checks

ENTRYPOINT ["checks"]
