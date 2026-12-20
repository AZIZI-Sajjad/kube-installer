# Kube Installer

Outil web écrit en Rust (axum) qui installe un cluster Kubernetes sur des VM existantes via SSH, puis gère les nœuds, les espaces de noms clients et les vclusters depuis une interface unique. L'interface est en HTML/JS simple, sans framework.

## Fonctionnalités

- Installation d'un master (`kubeadm init`, Calico v3.30.0, CIDR de pods 10.244.0.0/16, Kubernetes 1.33), puis des workers en parallèle via la commande join.
- Connexion SSH par clé, par mot de passe, ou les deux. Utilisateur non-root accepté : l'outil élève ses droits avec `sudo -n` ou `sudo -S` (mot de passe sudo saisi dans l'interface).
- Inspection de configuration à l'ajout de chaque nœud : swap, modules, sysctl, kubeadm/kubelet/containerd, appartenance à un cluster, plan de contrôle.
- Conservation d'un master déjà installé : enregistré sans aucune modification, et sa configuration reste intacte.
- Worker déjà membre du cluster et `Ready` : marqué opérationnel automatiquement.
- Actions sur les nœuds : test SSH, cordon + drain, uncordon, redémarrage, génération d'une commande join, retrait du cluster (workers) ou retrait de l'application seule.
- Commande join récupérée à la demande et masquée à l'écran.
- Espaces de noms clients : ResourceQuota, LimitRange, NetworkPolicy (trafic entrant limité au même namespace), suspension et reprise.
- vclusters via la CLI `vcluster` installée sur le master.

## Structure du dépôt

```bash
.
├── Cargo.toml              # Dépendances (axum, tokio, serde) et profil release optimisé
├── src/main.rs             # Serveur HTTP, logique SSH, API REST
├── static/
│   ├── index.html          # Interface web
│   └── logo.svg            # Logo, servi sur /logo.svg et utilisé comme favicon
├── scripts/
│   └── install-k8s.sh      # Préparation d'une VM et installation master/worker
├── entrypoint.sh           # Copie la clé SSH depuis /ssh-src, puis lance le binaire
├── Dockerfile              # Image multi-étapes (rust:1-alpine puis alpine:3.20)
└── .dockerignore           # Exclut target/, .git/ et les zips
```

## Prérequis

Pour la version conteneur :

- Docker.
- Une clé SSH privée `k8s_lab` dans `~/.ssh` de l'hôte, dont la clé publique est installée sur les VM cibles (ou des mots de passe saisis dans l'interface).
- Des VM Debian 12 ou 13 accessibles en SSH.

Pour la version native :

- Rust stable (`cargo`).
- `openssh-client` et `sshpass` installés sur la machine.

## Lancement avec Docker

Réseau hôte (l'interface écoute sur le port 8090) :

```bash
docker run -d --name kube-installer --network host \
  -e LISTEN=0.0.0.0:8090 \
  -v ~/.ssh:/ssh-src:ro \
  kube-installer:v1
```

Réseau bridge (l'application écoute sur 8080 dans le conteneur) :

```bash
docker run -d --name kube-installer \
  -p 8090:8080 \
  -v ~/.ssh:/ssh-src:ro \
  kube-installer:v1
```

Ouvre ensuite `http://localhost:8090`.

Si la clé est absente, `entrypoint.sh` l'indique dans les logs :

```bash
docker logs kube-installer
```

## Lancement natif

```bash
cargo build --release
LISTEN=127.0.0.1:8090 \
KEY_PATH=$HOME/.ssh/k8s_lab \
SCRIPT_PATH=$PWD/scripts/install-k8s.sh \
./target/release/kube-installer
```

## Variables d'environnement

| Variable | Défaut | Rôle |
|---|---|---|
| `LISTEN` | `0.0.0.0:8080` | Adresse et port d'écoute de l'interface web |
| `KEY_PATH` | `/root/.ssh/k8s_lab` | Clé SSH utilisée pour se connecter aux nœuds |
| `SCRIPT_PATH` | `/opt/kube-installer/scripts/install-k8s.sh` (dans l'image) | Script copié sur les nœuds pour l'installation |

## Utilisation

1. Définis le nom du cluster.
2. Ajoute le master : IP, nom d'hôte, utilisateur SSH, mots de passe éventuels, rôle Master. Pour un master déjà installé, coche « Master déjà installé : conserver sa configuration ».
3. Ajoute les workers (rôle Worker). Le premier nœud doit être un master.
4. Clique sur **Démarrer l'installation**. Le journal de chaque nœud affiche l'avancement.
5. Utilise **Vérifier le cluster** pour contrôler les nœuds et les pods système.

## Limites connues

- Un seul master est géré pour l'installation. Les masters supplémentaires sont refusés à l'installation, et il n'y a pas de HA (pas de `--control-plane-endpoint`).
- Les workers rejoignent via le premier master « Opérationnel ».
- Le script d'installation des workers installe Kubernetes 1.33 : un cluster existant dans une autre version ne doit pas être rejoint sans l'aligner.
- Un master ou worker en échec ne peut être retiré que de l'application, pas du cluster.
- L'état (liste des nœuds, journaux) est en mémoire : un redémarrage vide l'interface. Les serveurs ne sont pas modifiés par ce retrait.

## Sécurité

- L'interface n'a pas d'authentification. Ne l'expose que sur un réseau de confiance.
- Les mots de passe SSH et sudo sont gardés en mémoire seulement. Ils ne sont jamais renvoyés par l'API ni écrits dans les journaux.
- La commande join est générée à la demande ; elle n'apparaît pas dans les journaux.
- Dans le conteneur, la clé SSH est montée en lecture seule depuis l'hôte.

## Développement

```bash
cargo build --release
node --check <(sed -n '/<script>/,/<\/script>/p' static/index.html | sed '1d;$d')
```

Le binaire embarque `static/index.html` et `static/logo.svg` au moment de la compilation (`include_str!`) : après une modification de l'interface ou du logo, il faut recompiler.

## Construction de l'image

```bash
docker build -t <dockerhub-user>/kube-installer:v1 .
docker push <dockerhub-user>/kube-installer:v1
```

