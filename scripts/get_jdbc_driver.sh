#!/usr/bin/env bash
# Download the PostgreSQL JDBC driver that the Spark job needs (about 1 MB, from Maven Central).
set -euo pipefail
version=42.7.15
target="${1:-$(dirname "$0")/../data/jars}/postgresql-$version.jar"
url="https://repo1.maven.org/maven2/org/postgresql/postgresql/$version/postgresql-$version.jar"
[ -f "$target" ] && exit 0
mkdir -p "$(dirname "$target")"
curl -fsSL "$url" -o "$target.part"
[ "$(curl -fsSL "$url.sha1")" = "$(sha1sum "$target.part" | cut -d' ' -f1)" ]  # refuse a damaged download
mv "$target.part" "$target"
echo "saved $target"
