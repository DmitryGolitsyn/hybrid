#!/bin/sh
set -eu
dir=$(mktemp -d "${RUNNER_TEMP:?}/deny.XXXXXXXX")
cd "$dir"
name=cargo-deny-0.22.3-x86_64-unknown-linux-musl
curl --fail --silent --show-error --location --retry 3 "https://github.com/EmbarkStudios/cargo-deny/releases/download/0.22.3/$name.tar.gz" -o deny.tar.gz
echo 'f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c  deny.tar.gz' | sha256sum -c -
tar -xzf deny.tar.gz --strip-components=1 "$name/cargo-deny"
echo "$dir" >> "${GITHUB_PATH:?}"
