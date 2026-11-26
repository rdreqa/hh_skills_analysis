#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
mkdir -p .state/hw5/bin hw5/results
if ! test -x .state/hw5/bin/kind; then
  case "$(uname -s)/$(uname -m)" in
    Darwin/arm64) platform=darwin-arm64 ;;
    Darwin/x86_64) platform=darwin-amd64 ;;
    Linux/aarch64) platform=linux-arm64 ;;
    Linux/x86_64) platform=linux-amd64 ;;
    *) echo 'Unsupported platform' >&2; exit 1 ;;
  esac
  curl -fL "https://kind.sigs.k8s.io/dl/v0.32.0/kind-${platform}" -o .state/hw5/bin/kind
  chmod +x .state/hw5/bin/kind
fi
docker info >/dev/null
if ! .state/hw5/bin/kind get clusters | rg -qx hh-hw5; then
  .state/hw5/bin/kind create cluster --name hh-hw5 --image kindest/node:v1.35.0 \
    --config hw5/manifests/kind.yaml --kubeconfig .state/hw5/kubeconfig --wait 120s
fi
.state/hw5/bin/kind export kubeconfig --name hh-hw5 --kubeconfig .state/hw5/kubeconfig
docker build -t hh-skills-hw5:v2 -f hw5/Dockerfile .
docker image inspect rustfs/rustfs:1.0.1 >/dev/null 2>&1 || docker pull rustfs/rustfs:1.0.1
# Docker Desktop's containerd image store can retain an index without other
# architectures. kind load uses --all-platforms and fails on missing digests.
# Export/import only the actual host architecture instead.
case "$(uname -m)" in
  arm64|aarch64) image_platform=linux/arm64 ;;
  *) image_platform=linux/amd64 ;;
esac
hw5_image_archive=$(mktemp .state/hw5/image-XXXXXX)
trap 'rm -f "$hw5_image_archive"' EXIT
for image in hh-skills-hw5:v2 rustfs/rustfs:1.0.1; do
  docker save --platform "$image_platform" -o "$hw5_image_archive" "$image"
  docker exec -i hh-hw5-control-plane ctr -n k8s.io images import \
    --platform "$image_platform" - < "$hw5_image_archive"
done
kubectl --kubeconfig .state/hw5/kubeconfig --context kind-hh-hw5 get nodes -o wide
