#!/bin/bash
# Usage :
#   sudo ./install-k8s.sh master
#   sudo ./install-k8s.sh worker "kubeadm join 192.168.64.192:6443 --token ... --discovery-token-ca-cert-hash sha256:..."
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

[[ $EUID -eq 0 ]] || { echo "Lancer en root"; exit 1; }

ROLE="${1:-}"
JOIN_CMD="${2:-}"

K8S_MINOR="1.33"
CALICO_VERSION="v3.30.0"
POD_CIDR="10.244.0.0/16"

MASTER_NAME="k8s-master"
MASTER_IP="192.168.64.192"
WORKER_NAME="k8s-worker1"
WORKER_IP="192.168.64.193"

case "$ROLE" in
  master) NODE_NAME="$MASTER_NAME" ;;
  worker)
    NODE_NAME="$WORKER_NAME"
    [[ -n "$JOIN_CMD" ]] || { echo "Commande join manquante"; exit 1; }
    ;;
  *) echo "Usage: $0 master | worker \"<kubeadm join ...>\""; exit 1 ;;
esac

echo "== [1] Hostname et /etc/hosts ($NODE_NAME)"
hostnamectl set-hostname "$NODE_NAME"
for entry in "$MASTER_IP $MASTER_NAME" "$WORKER_IP $WORKER_NAME"; do
  grep -qF "$entry" /etc/hosts || echo "$entry" >> /etc/hosts
done

echo "== [2] Système : swap, modules, sysctl, firewall"
swapoff -a
sed -i '/\sswap\s/s/^/#/' /etc/fstab

cat > /etc/modules-load.d/k8s.conf <<MODS
overlay
br_netfilter
MODS
modprobe overlay
modprobe br_netfilter

cat > /etc/sysctl.d/k8s.conf <<SYS
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
SYS
sysctl --system >/dev/null

ufw disable 2>/dev/null || true
systemctl disable --now ufw 2>/dev/null || true

echo "== [3] containerd"
apt-get update -qq
apt-get install -y -qq ca-certificates curl gnupg

install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc

cat > /etc/apt/sources.list.d/docker.sources <<DOCKER
Types: deb
URIs: https://download.docker.com/linux/debian
Suites: $(. /etc/os-release && echo "$VERSION_CODENAME")
Components: stable
Signed-By: /etc/apt/keyrings/docker.asc
DOCKER

apt-get update -qq
apt-get install -y -qq containerd.io || apt-get install -y -qq containerd

mkdir -p /etc/containerd
containerd config default > /etc/containerd/config.toml
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml
systemctl enable --now containerd
systemctl restart containerd

echo "== [4] kubeadm, kubelet, kubectl (v${K8S_MINOR})"
curl -fsSL "https://pkgs.k8s.io/core:/stable:/v${K8S_MINOR}/deb/Release.key" \
  | gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v${K8S_MINOR}/deb/ /" \
  > /etc/apt/sources.list.d/kubernetes.list
apt-get update -qq
apt-get install -y -qq kubelet kubeadm kubectl
apt-mark hold kubelet kubeadm kubectl
systemctl enable kubelet

if [[ "$ROLE" == "master" ]]; then
  echo "== [5] kubeadm init"
  if [[ ! -f /etc/kubernetes/admin.conf ]]; then
    kubeadm init \
      --apiserver-advertise-address="$MASTER_IP" \
      --pod-network-cidr="$POD_CIDR"
  else
    echo "Cluster déjà initialisé, étape ignorée"
  fi

  mkdir -p /root/.kube
  cp -f /etc/kubernetes/admin.conf /root/.kube/config
  chmod 600 /root/.kube/config
  export KUBECONFIG=/etc/kubernetes/admin.conf

  echo "== [6] Calico"
  curl -fsSL "https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VERSION}/manifests/calico.yaml" -o /root/calico.yaml
  sed -i 's|# - name: CALICO_IPV4POOL_CIDR|- name: CALICO_IPV4POOL_CIDR|; s|#   value: "192.168.0.0/16"|  value: "10.244.0.0/16"|' /root/calico.yaml
  grep -q 'value: "10.244.0.0/16"' /root/calico.yaml \
    || { echo "Patch du CIDR Calico non appliqué, arrêt"; exit 1; }
  kubectl apply -f /root/calico.yaml
  kubectl -n kube-system rollout status ds/calico-node --timeout=300s
  kubectl wait --for=condition=Ready "node/$MASTER_NAME" --timeout=300s

  echo "== [7] Commande join"
  {
    echo '#!/bin/bash'
    kubeadm token create --print-join-command 2>/dev/null
  } > /root/join-command.sh
  chmod 600 /root/join-command.sh

  kubectl get nodes -o wide
  echo "[OK] Master prêt. Commande join : /root/join-command.sh (valable 24 h)"
else
  echo "== [5] Join au cluster"
  bash -c "$JOIN_CMD"
  echo "[OK] Worker $NODE_NAME joint au cluster"
fi
