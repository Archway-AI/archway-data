FROM rust:1-slim-bookworm AS build
ENV CARGO_BUILD_JOBS=4
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
# The worker also embeds this script with include_str! at compile time.
COPY python/archway_data_worker/server.py python/archway_data_worker/server.py
RUN cargo build --release --locked -p archway-data-cli

FROM python:3.11.13-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 0700 -o 65532 -g 65532 \
       /var/lib/archway-data/work /var/lib/archway-data/state /var/lib/archway-data/receipts
COPY --from=build /src/target/release/archway-data /usr/local/bin/archway-data
COPY python/archway_data_worker/server.py /opt/archway/python/archway_data_worker/server.py
WORKDIR /var/lib/archway-data
USER 65532:65532
STOPSIGNAL SIGTERM
# Live healthchecks require ARCHWAY_SYNC_MANIFEST. Production images add the dlt venv.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["/usr/local/bin/archway-data", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/archway-data"]
CMD ["--help"]
