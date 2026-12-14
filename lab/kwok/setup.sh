#!/bin/bash
# Kubernetes' binaries and KWOK, each checked against the digest pinned here, etcd and its benchmark as test/bench builds
# them, Kitva from the tree, and the certificates, all under $WORK (default: .work beside this script), for the
# architecture of this machine. What is there already is kept; Kitva is built again once a source file is newer.
# usage: setup.sh
set -euo pipefail

LAB=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$LAB/../.." && pwd)
WORK=${WORK:-$LAB/.work}
mkdir -p "$WORK"
WORK=$(cd "$WORK" && pwd)
BIN=$WORK/bin
PKI=$WORK/pki
K8S=v1.37.4
KWOK=v0.8.0

case "$(uname -m)" in
  x86_64) ARCH=amd64 ;;
  aarch64 | arm64) ARCH=arm64 ;;
  *) echo "setup.sh: no binaries for $(uname -m)" >&2; exit 1 ;;
esac

declare -A SHA=(
  [amd64/kube-apiserver]=e577946745b75dde78963ea034a0bc5928226af7be96523cc6ce1e0bac134715
  [amd64/kube-controller-manager]=eaffef3cd536741b6d55575d729dc5e58613a62079efdc727e92c165e3689099
  [amd64/kube-scheduler]=16d7e088a0ddf345e9552251d637a2d0b40006a5ad20b37991779adcbaff6fb6
  [amd64/kubectl]=dbb78632a3ce9f64c5dbe98bf4200d3063ef67f806745cdf95caf0e1497f4ca8
  [amd64/kwok]=f5a4385a2ae1b9dd7f8acae18e002a75c0ebba124ae9d7259aa8dadb50711f46
  [arm64/kube-apiserver]=684a9d943383e94eaf83c04883949faa83d7e1b8cf1ddbad747ff67cd66e6d41
  [arm64/kube-controller-manager]=d8778af88420ee83fdfcc9641e35b04d87b305efbe9b2361e8940d7946e3533f
  [arm64/kube-scheduler]=214fbb1b11e49f7064f0a1e03c6fd192be10dd7aae370c6bc8845365fd185cf9
  [arm64/kubectl]=266da77a984d697e61062c7e37ddfee81b95804913ea7e564a9188a04784d871
  [arm64/kwok]=628f7d277860f524a2a775c217adcc58828e7b59ab0933680315784f1b8b0e37
  [stage-fast.yaml]=2f28d95564ec43056c0873f7a25ac7d2a5bba4c8496c72f8b3ee73fd4f54ee24
)

# fetch <file> <url> <digest> <mode>: downloaded unless the file is there and has the digest, and kept only if it has it.
fetch() {
  local file=$1 url=$2 sum=$3 mode=$4 tmp
  if [ -f "$file" ] && echo "$sum  $file" | sha256sum -c --quiet 2> /dev/null; then
    return
  fi
  tmp=$(mktemp "$file.XXXXXX")
  curl -sSfL -o "$tmp" "$url"
  if ! echo "$sum  $tmp" | sha256sum -c --quiet; then
    rm -f "$tmp"
    echo "setup.sh: $url is not the file whose digest is pinned" >&2
    exit 1
  fi
  chmod "$mode" "$tmp"
  mv "$tmp" "$file"
}

# stale <binary> <path>...: the binary is missing, or a Go source, go.mod or go.sum under the paths is newer.
stale() {
  [ ! -x "$1" ] || [ -n "$(find "${@:2}" -type f \( -name '*.go' -o -name go.mod -o -name go.sum \) -newer "$1" -print -quit)" ]
}

# gobuild <dir> <binary> <package>: as test/bench builds them.
gobuild() {
  (cd "$1" && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -buildvcs=false -o "$2" "$3")
}

mkdir -p "$BIN"
for b in kube-apiserver kube-controller-manager kube-scheduler kubectl; do
  fetch "$BIN/$b" "https://dl.k8s.io/release/$K8S/bin/linux/$ARCH/$b" "${SHA[$ARCH/$b]}" 755
done
fetch "$BIN/kwok" "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK/kwok-linux-$ARCH" "${SHA[$ARCH/kwok]}" 755
fetch "$WORK/stage-fast.yaml" "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK/stage-fast.yaml" "${SHA[stage-fast.yaml]}" 644

if stale "$BIN/etcd" "$REPO/test/bench/go.mod" "$REPO/test/bench/go.sum"; then
  gobuild "$REPO/test/bench" "$BIN/etcd" go.etcd.io/etcd/server/v3
fi
if stale "$BIN/benchmark" "$REPO/test/bench/go.mod" "$REPO/test/bench/go.sum"; then
  gobuild "$REPO/test/bench" "$BIN/benchmark" go.etcd.io/etcd/v3/tools/benchmark
fi
if stale "$BIN/kitva" "$REPO"; then
  gobuild "$REPO" "$BIN/kitva" ./cmd/kitva
fi

if [ ! -f "$PKI/ca.crt" ]; then
  tmp=$(mktemp -d "$WORK/pki.XXXXXX")
  (
    cd "$tmp"
    openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -subj /CN=kitva-kwok-ca -days 3650 \
      -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out ca.crt 2> /dev/null
    cert() {
      openssl req -new -newkey rsa:2048 -nodes -keyout "$1.key" -subj "$2" -out "$1.csr" 2> /dev/null
      printf '%b' "$3" > "$1.ext"
      openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 3650 -extfile "$1.ext" -out "$1.crt" 2> /dev/null
    }
    cert apiserver /CN=kube-apiserver 'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,DNS:kubernetes,DNS:kubernetes.default,DNS:kubernetes.default.svc,IP:127.0.0.1,IP:10.96.0.1\n'
    cert store /CN=store 'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n'
    cert etcd-client /CN=kube-apiserver-etcd-client 'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n'
    cert admin /O=system:masters/CN=admin 'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n'
    openssl genrsa -out sa.key 2048 2> /dev/null
    openssl rsa -in sa.key -pubout -out sa.pub 2> /dev/null
  )
  rm -rf "$PKI"
  mv "$tmp" "$PKI"
fi

echo "ready under $WORK"
