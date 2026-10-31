# HDFS image built from the official Apache Hadoop binary tarball.
# Reason (BLK-003 / ADR-003): Docker Hub apache/hadoop images are amd64-only; annarbor is arm64.
FROM eclipse-temurin:17-jre-noble

ARG HADOOP_VERSION=3.4.3
ARG TARGETARCH
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates procps \
 && rm -rf /var/lib/apt/lists/*

# Download + verify SHA-512 published by Apache, then unpack. Docs are dropped to save space.
RUN set -eux; \
    case "${TARGETARCH:-arm64}" in arm64) f="hadoop-${HADOOP_VERSION}-aarch64.tar.gz" ;; *) f="hadoop-${HADOOP_VERSION}.tar.gz" ;; esac; \
    base="https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}"; \
    arch="https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}"; \
    curl -fsSL --retry 3 -o "/tmp/$f" "$base/$f" || curl -fsSL --retry 3 -o "/tmp/$f" "$arch/$f"; \
    curl -fsSL --retry 3 -o "/tmp/$f.sha512" "$arch/$f.sha512"; \
    expected="$(tr -d '\n' < /tmp/$f.sha512 | awk '{print $NF}' | tr 'A-F' 'a-f')"; \
    actual="$(sha512sum /tmp/$f | awk '{print $1}')"; \
    echo "expected=$expected"; echo "actual=$actual"; \
    [ "$expected" = "$actual" ]; \
    tar -xzf "/tmp/$f" -C /opt; mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop; \
    rm -rf /opt/hadoop/share/doc /tmp/*; \
    echo "$f sha512=$actual" > /opt/hadoop/SOURCE_SHA512

COPY core-site.xml hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /usr/local/bin/hdfs-entrypoint.sh
RUN chmod 755 /usr/local/bin/hdfs-entrypoint.sh && mkdir -p /hadoop/dfs/name /hadoop/dfs/data

ENTRYPOINT ["/usr/local/bin/hdfs-entrypoint.sh"]
