#!/usr/bin/env bash
set -euo pipefail

bin="${1:?Usage: install-tools.sh BIN_DIR lint|build|cluster}"
mkdir -p "$bin"
bin="$(realpath "$bin")"
downloads="$(mktemp -d)"
trap 'rm -rf "$downloads"' EXIT
cd "$downloads"

fetch() {
  curl --fail --show-error --silent --location --retry 3 "$1" -o "$2"
}

case "${2:?Tool group required}" in
  lint)
    fetch https://github.com/rhysd/actionlint/releases/download/v1.7.7/actionlint_1.7.7_linux_amd64.tar.gz actionlint.tar.gz
    tar -xzf actionlint.tar.gz -C "$bin" actionlint
    fetch https://github.com/koalaman/shellcheck/releases/download/v0.10.0/shellcheck-v0.10.0.linux.x86_64.tar.xz shellcheck.tar.xz
    tar -xJf shellcheck.tar.xz -C "$bin" --strip-components=1 shellcheck-v0.10.0/shellcheck
    fetch https://github.com/hadolint/hadolint/releases/download/v2.12.0/hadolint-Linux-x86_64 "$bin/hadolint"
    chmod +x "$bin/hadolint"
    ;;
  build)
    fetch https://archive.apache.org/dist/maven/maven-3/3.8.8/binaries/apache-maven-3.8.8-bin.tar.gz maven.tar.gz
    printf '%s  maven.tar.gz\n' '332088670d14fa9ff346e6858ca0acca304666596fec86eea89253bd496d3c90deae2be5091be199f48e09d46cec817c6419d5161fb4ee37871503f472765d00' | sha512sum --check
    tar -xzf maven.tar.gz -C "$bin"
    ln -sfn "$bin/apache-maven-3.8.8/bin/mvn" "$bin/mvn"
    ;;
  cluster)
    fetch https://get.helm.sh/helm-v3.17.4-linux-amd64.tar.gz helm.tar.gz
    tar -xzf helm.tar.gz -C "$bin" --strip-components=1 linux-amd64/helm
    fetch https://github.com/yannh/kubeconform/releases/download/v0.6.7/kubeconform-linux-amd64.tar.gz kubeconform.tar.gz
    tar -xzf kubeconform.tar.gz -C "$bin" kubeconform
    fetch https://kind.sigs.k8s.io/dl/v0.27.0/kind-linux-amd64 "$bin/kind"
    fetch https://dl.k8s.io/release/v1.32.2/bin/linux/amd64/kubectl "$bin/kubectl"
    chmod +x "$bin/kind" "$bin/kubectl"
    ;;
  *) echo "Unknown tool group: $2" >&2; exit 2 ;;
esac
