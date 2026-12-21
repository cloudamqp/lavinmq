#!/bin/sh -eu

# Install Crystal (matching Dockerfile) and system dependencies
CRYSTAL_VER=$(sed -n 's|^FROM 84codes/crystal:\([0-9.]*\).*|\1|p' Dockerfile)

. /etc/os-release
curl -fsSL https://packagecloud.io/84codes/crystal/gpgkey | gpg --dearmor \
  | sudo tee /usr/share/keyrings/84codes-crystal.gpg
echo "deb [signed-by=/usr/share/keyrings/84codes-crystal.gpg] https://packagecloud.io/84codes/crystal/$ID $VERSION_CODENAME main" \
  | sudo tee /etc/apt/sources.list.d/84codes-crystal.list
sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y "crystal=${CRYSTAL_VER}-*" liblz4-dev etcd-server

make -j deps
