#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
k=(kubectl --kubeconfig .state/hw5/kubeconfig --context kind-hh-hw5)
case "${1:-experiments}" in
  experiments)
    # Keep RustFS, its PVC, data, finished calculation jobs and all local evidence.
    "${k[@]}" delete namespace hw5-scheduling hw5-quota --ignore-not-found=true
    "${k[@]}" delete priorityclass hw5-low hw5-high --ignore-not-found=true
    ;;
  compute)
    "${k[@]}" delete jobs --all -n hw5
    "${k[@]}" delete namespace hw5-scheduling hw5-quota --ignore-not-found=true
    "${k[@]}" delete priorityclass hw5-low hw5-high --ignore-not-found=true
    ;;
  cluster)
    echo 'This deletes only hh-hw5, including its Kubernetes RustFS volume.'
    test "${CONFIRM_DELETE_HW5:-}" = yes || { echo 'Set CONFIRM_DELETE_HW5=yes explicitly'; exit 1; }
    .state/hw5/bin/kind delete cluster --name hh-hw5 --kubeconfig .state/hw5/kubeconfig
    ;;
  *) echo 'Usage: cleanup.sh [experiments|compute|cluster]' >&2; exit 1 ;;
esac
