#!/usr/bin/env bash
# Download Delta Lake for tests/test_lakehouse.py (about 11 MB, from Maven Central). Databricks has it built in.
set -euo pipefail
target="$(dirname "$0")/../data/jars/delta"
mkdir -p "$target"
while read -r path; do
    file="$target/$(basename "$path")"
    [ -f "$file" ] && continue
    url="https://repo1.maven.org/maven2/$path"
    curl -fsSL "$url" -o "$file.part"
    [ "$(curl -fsSL "$url.sha1" | cut -c1-40)" = "$(sha1sum "$file.part" | cut -d' ' -f1)" ]  # refuse a damaged download
    mv "$file.part" "$file"
    echo "saved $file"
done <<'JARS'
io/delta/delta-spark_4.3_2.13/4.5.0/delta-spark_4.3_2.13-4.5.0.jar
io/delta/delta-storage/4.5.0/delta-storage-4.5.0.jar
com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar
JARS
