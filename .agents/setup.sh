#!/bin/sh
set -eu

# Install Crystal (matching Dockerfile) and system dependencies
CRYSTAL_VER=$(sed -n 's|^FROM 84codes/crystal:\([0-9.]*\).*|\1|p' Dockerfile)
APT_PKGS="liblz4-dev libssl-dev libpcre2-dev libyaml-dev libxml2-dev libgmp-dev zlib1g-dev etcd-server help2man dpkg-dev"

if ! crystal --version 2>/dev/null | grep -qF "Crystal $CRYSTAL_VER" || ! dpkg -s $APT_PKGS >/dev/null 2>&1; then
  . /etc/os-release
  curl -fsSL https://packagecloud.io/84codes/crystal/gpgkey | gpg --dearmor \
    | sudo tee /usr/share/keyrings/84codes-crystal.gpg >/dev/null
  echo "deb [signed-by=/usr/share/keyrings/84codes-crystal.gpg] https://packagecloud.io/84codes/crystal/$ID $VERSION_CODENAME main" \
    | sudo tee /etc/apt/sources.list.d/84codes-crystal.list >/dev/null
  sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    "crystal=${CRYSTAL_VER}-*" $APT_PKGS
fi

make -j deps
