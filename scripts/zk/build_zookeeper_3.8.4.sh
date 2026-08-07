#!/usr/bin/env bash
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
ZK_VERSION="3.8.4"
ZK_SOURCE="${ZK_SOURCE:-$ROOT/../zookeeper-release-$ZK_VERSION}"
ZK_BUILD_ROOT="${ZK_BUILD_ROOT:-$ROOT/.zk}"
ZK_PREFIX="${ZK_PREFIX:-$ZK_BUILD_ROOT/install}"
JOBS="${JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)}"

if [[ ! -d "$ZK_SOURCE" ]]; then
    archive="$ROOT/../zookeeper-release-$ZK_VERSION.zip"
    [[ -f "$archive" ]] || { echo "Set ZK_SOURCE or place $archive next to the Valkey tree" >&2; exit 1; }
    command -v unzip >/dev/null || { echo "unzip is required" >&2; exit 1; }
    unzip -q "$archive" -d "$ROOT/.."
fi

command -v mvn >/dev/null || { echo "mvn is required to generate ZooKeeper Jute sources" >&2; exit 1; }
if [[ ! -f "$ZK_SOURCE/zookeeper-client/zookeeper-client-c/generated/zookeeper.jute.c" ]]; then
    (cd "$ZK_SOURCE" && mvn -pl zookeeper-jute -am generate-sources -DskipTests)
fi

command -v autoreconf >/dev/null || { echo "autoconf, automake and libtool are required for libzookeeper_mt" >&2; exit 1; }
(cd "$ZK_SOURCE/zookeeper-client/zookeeper-client-c" && autoreconf -if)
rm -rf -- "$ZK_BUILD_ROOT/c-client"
mkdir -p "$ZK_BUILD_ROOT/c-client"
(cd "$ZK_BUILD_ROOT/c-client" && \
    "$ZK_SOURCE/zookeeper-client/zookeeper-client-c/configure" --prefix="$ZK_PREFIX" --without-cppunit && \
    make -j"$JOBS" && make install)

if [[ -z "${ZK_SKIP_JAVA_BUILD:-}" ]]; then
    (cd "$ZK_SOURCE" && mvn -pl zookeeper-assembly -am package -DskipTests -Dcheckstyle.skip -Drat.skip -T "$JOBS")
    archive="$(find "$ZK_SOURCE/zookeeper-assembly/target" -maxdepth 1 -name "apache-zookeeper-$ZK_VERSION-bin.tar.gz" -print -quit)"
    [[ -n "$archive" ]] || { echo "ZooKeeper binary assembly was not produced" >&2; exit 1; }
    rm -rf -- "$ZK_BUILD_ROOT/dist"
    mkdir -p "$ZK_BUILD_ROOT/dist"
    tar -xzf "$archive" -C "$ZK_BUILD_ROOT/dist" --strip-components=1
fi

cat <<EOF
ZooKeeper $ZK_VERSION build complete.
C headers: $ZK_PREFIX/include
C libraries: $ZK_PREFIX/lib
Build Valkey with:
  make BUILD_ZK_HA=yes MALLOC=libc ZKHA_CFLAGS=-I$ZK_PREFIX/include ZKHA_LIBS=-L$ZK_PREFIX/lib\ -lzookeeper_mt -j$JOBS
EOF
