# The two checkers for the specifications in this directory. scripts/spec.sh builds and runs it.
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS tools
WORKDIR /opt
ADD --checksum=sha256:18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0 https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_x64_linux_hotspot_21.0.13.1_2.tar.gz java.tgz
ADD --checksum=sha256:a756e96af249bf33cd7629667a49472cb26ac8227c48583da139b414834d59df https://github.com/apalache-mc/apalache/releases/download/v0.63.0/apalache-0.63.0.tgz apalache.tgz
ADD --checksum=sha256:31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c --chmod=644 https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar tla2tools.jar
RUN mkdir java apalache && \
    tar -xzf java.tgz -C java --strip-components=1 && \
    tar -xzf apalache.tgz -C apalache --strip-components=1 && \
    rm java.tgz apalache.tgz

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY --from=tools /opt /opt
ENV PATH=/opt/java/bin:/opt/apalache/bin:$PATH CLASSPATH=/opt/tla2tools.jar TMPDIR=/tmp
USER nobody
WORKDIR /spec
