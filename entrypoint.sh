#!/bin/sh
set -e

# Le montage ~/.ssh est en lecture seule et appartient à l'utilisateur de l'hôte.
# ssh refuse une clé dont le propriétaire ou les droits sont incorrects :
# on la copie dans le conteneur avec les bons droits.
mkdir -p /root/.ssh
chmod 700 /root/.ssh
if [ -f /ssh-src/k8s_lab ]; then
  cp /ssh-src/k8s_lab /root/.ssh/k8s_lab
  chmod 600 /root/.ssh/k8s_lab
else
  echo "Clé /ssh-src/k8s_lab introuvable : montez ~/.ssh sur /ssh-src" >&2
fi

exec kube-installer "$@"
