# The two checkers for the specifications in this directory. scripts/spec.sh builds and runs it.
# TLC is the one inside Apalache: its own release file is replaced with every change, so it cannot be pinned.
FROM --platform=linux/amd64 debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS tools
WORKDIR /opt
ADD --checksum=sha256:18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0 https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_x64_linux_hotspot_21.0.13.1_2.tar.gz java.tgz
ADD --checksum=sha256:a756e96af249bf33cd7629667a49472cb26ac8227c48583da139b414834d59df https://github.com/apalache-mc/apalache/releases/download/v0.63.0/apalache-0.63.0.tgz apalache.tgz
RUN mkdir java apalache && \
    tar -xzf java.tgz -C java --strip-components=1 && \
    tar -xzf apalache.tgz -C apalache --strip-components=1 && \
    rm java.tgz apalache.tgz

FROM --platform=linux/amd64 debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY --from=tools /opt /opt
ENV PATH=/opt/java/bin:/opt/apalache/bin:$PATH CLASSPATH=/opt/apalache/lib/apalache.jar TMPDIR=/tmp
USER nobody
WORKDIR /spec
