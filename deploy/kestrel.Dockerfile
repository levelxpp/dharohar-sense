# Kestrel broker built from source (github.com/levelxpp/Kestrel).
FROM debian:bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake make git ca-certificates && rm -rf /var/lib/apt/lists/*
ARG KESTREL_REF=main
RUN git clone --depth 1 --branch ${KESTREL_REF} https://github.com/levelxpp/Kestrel.git /kestrel
WORKDIR /kestrel
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j --target kestrel-broker

FROM debian:bookworm-slim
COPY --from=build /kestrel/build/kestrel-broker /usr/local/bin/kestrel-broker
VOLUME /data
ENTRYPOINT ["kestrel-broker"]
