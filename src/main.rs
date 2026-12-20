use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::Html,
    routing::{delete, get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::Ipv4Addr,
    process::Stdio,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::sleep,
};

#[derive(Clone, Serialize)]
struct Node {
    id: u64,
    name: String,
    ip: String,
    role: String,
    user: String,
    status: String,
    ssh_ok: bool,
    join_cmd: String,
    config: Value,
    adopt: bool,
    log: String,
}

struct Inner {
    cluster: String,
    next_id: u64,
    nodes: Vec<Node>,
}

#[derive(Clone)]
struct AppState {
    inner: Arc<Mutex<Inner>>,
    key: String,
    script: String,
}

type ApiResult = Result<Json<Value>, (StatusCode, Json<Value>)>;

// Identifiants par IP : (mot de passe SSH, mot de passe sudo).
// Gardés en mémoire uniquement : jamais renvoyés par l'API, jamais écrits dans le journal.
static CREDS: OnceLock<Mutex<HashMap<String, (String, String)>>> = OnceLock::new();

fn creds_store() -> &'static Mutex<HashMap<String, (String, String)>> {
    CREDS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn creds_of(ip: &str) -> (String, String) {
    creds_store().lock().unwrap().get(ip).cloned().unwrap_or_default()
}

fn fail(code: StatusCode, msg: &str) -> (StatusCode, Json<Value>) {
    (code, Json(json!({ "error": msg })))
}

fn snapshot(st: &AppState) -> Json<Value> {
    let g = st.inner.lock().unwrap();
    Json(json!({ "cluster": g.cluster, "nodes": g.nodes }))
}

fn get_node(st: &AppState, id: u64) -> Option<Node> {
    st.inner.lock().unwrap().nodes.iter().find(|n| n.id == id).cloned()
}

fn update<F: FnOnce(&mut Node)>(st: &AppState, id: u64, f: F) {
    let mut g = st.inner.lock().unwrap();
    if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) {
        f(n);
    }
}

fn log(st: &AppState, id: u64, line: &str) {
    update(st, id, |n| {
        n.log.push('\n');
        n.log.push_str(line);
    });
}

fn busy(status: &str) -> bool {
    matches!(status, "testing" | "waiting" | "running" | "rebooting" | "removing")
}

fn master_endpoint(st: &AppState) -> Option<Node> {
    st.inner
        .lock()
        .unwrap()
        .nodes
        .iter()
        .find(|n| n.role == "master" && n.status == "ready")
        .cloned()
}

fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

fn require(st: &AppState, id: u64) -> Result<Node, (StatusCode, Json<Value>)> {
    get_node(st, id).ok_or_else(|| fail(StatusCode::NOT_FOUND, "Nœud introuvable"))
}

fn require_idle(st: &AppState, id: u64) -> Result<Node, (StatusCode, Json<Value>)> {
    let n = require(st, id)?;
    if busy(&n.status) {
        return Err(fail(StatusCode::CONFLICT, "Opération en cours sur ce nœud"));
    }
    Ok(n)
}

// ---------- SSH / SCP ----------

// Avec mot de passe SSH : sshpass lit le mot de passe dans SSHPASS (jamais sur la ligne de commande).
fn wrap_cmd(pass: &str, bin: &str) -> Command {
    if pass.is_empty() {
        Command::new(bin)
    } else {
        let mut c = Command::new("sshpass");
        c.arg("-e").arg(bin).env("SSHPASS", pass);
        c
    }
}

fn ssh(key: &str, user: &str, ip: &str) -> Command {
    let (pass, _) = creds_of(ip);
    let mut c = wrap_cmd(&pass, "ssh");
    if pass.is_empty() {
        c.args(["-i", key, "-o", "BatchMode=yes"]);
    } else {
        c.args(["-i", key]);
    }
    c.args(["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10"]);
    c.arg(format!("{user}@{ip}"));
    c
}

// Utilisateur non root : la commande est exécutée via sudo, avec ou sans mot de passe.
fn priv_cmd(user: &str, ip: &str, cmd: &str) -> String {
    if user == "root" {
        return cmd.to_string();
    }
    let (_, sudo) = creds_of(ip);
    let quoted = cmd.replace('\'', "'\\''");
    if sudo.is_empty() {
        format!("sudo -n sh -c '{quoted}'")
    } else {
        format!("sudo -S -p '' sh -c '{quoted}'")
    }
}

// Le mot de passe sudo part sur l'entrée standard, jamais sur la ligne de commande.
fn needs_sudo_input(user: &str, ip: &str) -> Option<String> {
    let (_, sudo) = creds_of(ip);
    if user != "root" && !sudo.is_empty() {
        Some(sudo)
    } else {
        None
    }
}

async fn exec_capture(key: &str, user: &str, ip: &str, cmd: &str, elevate: bool) -> Result<String, String> {
    let sudo_input = if elevate { needs_sudo_input(user, ip) } else { None };
    let wrapped = if elevate { priv_cmd(user, ip, cmd) } else { cmd.to_string() };
    let mut c = ssh(key, user, ip);
    c.arg(wrapped)
        .stdin(if sudo_input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = c.spawn().map_err(|e| e.to_string())?;
    if let (Some(pw), Some(mut si)) = (sudo_input, child.stdin.take()) {
        let _ = si.write_all(format!("{pw}\n").as_bytes()).await;
    }
    let out = child.wait_with_output().await.map_err(|e| e.to_string())?;
    // En succès, seule la sortie standard compte : les avertissements du client ssh
    // (stderr) ne doivent pas corrompre le JSON renvoyé par kubectl.
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    if out.status.success() {
        Ok(stdout.trim().to_string())
    } else {
        Err(format!("{stdout}{stderr}").trim().to_string())
    }
}

// Commande simple, sans élévation (test de connexion, etc.).
async fn ssh_capture(key: &str, user: &str, ip: &str, cmd: &str) -> Result<String, String> {
    exec_capture(key, user, ip, cmd, false).await
}

// Commande d'administration, exécutée en root (directement ou via sudo).
async fn ssh_priv(key: &str, user: &str, ip: &str, cmd: &str) -> Result<String, String> {
    exec_capture(key, user, ip, cmd, true).await
}

async fn ssh_stream(st: &AppState, log_id: u64, user: &str, ip: &str, cmd: &str) -> bool {
    let sudo_input = needs_sudo_input(user, ip);
    let mut c = ssh(&st.key, user, ip);
    c.arg(format!("{} 2>&1", priv_cmd(user, ip, cmd)))
        .stdin(if sudo_input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = match c.spawn() {
        Ok(c) => c,
        Err(e) => {
            log(st, log_id, &format!("erreur ssh : {e}"));
            return false;
        }
    };
    if let (Some(pw), Some(mut si)) = (sudo_input, child.stdin.take()) {
        let _ = si.write_all(format!("{pw}\n").as_bytes()).await;
    }
    if let Some(out) = child.stdout.take() {
        let mut lines = BufReader::new(out).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            log(st, log_id, &line);
        }
    }
    child.wait().await.map(|s| s.success()).unwrap_or(false)
}

async fn scp(st: &AppState, user: &str, ip: &str, local: &str, remote: &str) -> bool {
    let (pass, _) = creds_of(ip);
    let mut c = wrap_cmd(&pass, "scp");
    if pass.is_empty() {
        c.args(["-i", st.key.as_str(), "-o", "BatchMode=yes"]);
    } else {
        c.args(["-i", st.key.as_str()]);
    }
    c.args(["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10", local]);
    c.arg(format!("{user}@{ip}:{remote}"));
    c.status().await.map(|s| s.success()).unwrap_or(false)
}

// ---------- Opérations de cycle de vie ----------

// Copie le script dans /tmp (scp sans droits root), puis le place dans /root.
async fn place_script(st: &AppState, user: &str, ip: &str) -> bool {
    if !scp(st, user, ip, &st.script, "/tmp/install-k8s.sh").await {
        return false;
    }
    ssh_priv(
        &st.key,
        user,
        ip,
        "install -m 700 /tmp/install-k8s.sh /root/install-k8s.sh && rm -f /tmp/install-k8s.sh",
    )
    .await
    .is_ok()
}

// Inventaire en lecture seule : rien n'est modifié sur le nœud.
const INSPECT: &[&str] = &[
    r#"echo host=$(hostname)"#,
    r#"echo os=$(. /etc/os-release 2>/dev/null; echo "$PRETTY_NAME")"#,
    r#"echo kernel=$(uname -r)"#,
    r#"echo arch=$(uname -m)"#,
    r#"echo cpu=$(nproc)"#,
    r#"echo mem_mb=$(( $(grep MemTotal /proc/meminfo | tr -s " " | cut -d " " -f2) / 1024 ))"#,
    r#"echo swap=$(swapon --show --noheadings 2>/dev/null | wc -l)"#,
    r#"echo containerd=$(systemctl is-active containerd 2>/dev/null)"#,
    r#"echo kubelet_svc=$(systemctl is-active kubelet 2>/dev/null)"#,
    r#"echo kubelet_bin=$(command -v kubelet >/dev/null 2>&1 && echo yes || echo no)"#,
    r#"echo kubeadm_bin=$(command -v kubeadm >/dev/null 2>&1 && echo yes || echo no)"#,
    r#"echo kubelet_version=$(kubelet --version 2>/dev/null | cut -d " " -f2)"#,
    r#"echo kubeadm_version=$(kubeadm version -o short 2>/dev/null)"#,
    r#"echo joined=$(test -f /etc/kubernetes/kubelet.conf && echo yes || echo no)"#,
    r#"echo control_plane=$(test -f /etc/kubernetes/manifests/kube-apiserver.yaml && echo yes || echo no)"#,
    r#"echo api_server=$(sed -n "s/ *server: //p" /etc/kubernetes/kubelet.conf 2>/dev/null | head -n 1)"#,
    r#"echo admin_conf=$(test -f /etc/kubernetes/admin.conf && echo yes || echo no)"#,
    r#"echo ip_forward=$(sysctl -n net.ipv4.ip_forward 2>/dev/null)"#,
    r#"echo br_netfilter=$(lsmod | grep -c "^br_netfilter")"#,
    r#"echo pods=$(crictl ps -q 2>/dev/null | wc -l)"#,
];

// Inspecte le nœud, stocke le résultat dans `config` et l'écrit dans le journal.
async fn inspect_node(st: &AppState, id: u64) -> Result<(), String> {
    let n = get_node(st, id).ok_or("nœud introuvable")?;
    let out = ssh_priv(&st.key, &n.user, &n.ip, &INSPECT.join("; ")).await?;
    let mut map = serde_json::Map::new();
    for line in out.lines() {
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.trim().to_string(), Value::String(v.trim().to_string()));
        }
    }
    if map.is_empty() {
        return Err("sortie vide".into());
    }
    let get = |k: &str| map.get(k).and_then(Value::as_str).unwrap_or("").to_string();
    let yes = |k: &str| get(k) == "yes";
    let (verdict, label) = if yes("joined") || yes("control_plane") {
        ("cluster", "Déjà membre d'un cluster Kubernetes")
    } else if yes("kubelet_bin") || yes("kubeadm_bin") || get("containerd") == "active" {
        ("partial", "Paquets Kubernetes ou containerd présents, hors cluster")
    } else {
        ("clean", "Vierge : aucune trace de Kubernetes")
    };
    let mut warnings: Vec<String> = Vec::new();
    if get("swap") != "0" {
        warnings.push("Swap actif".to_string());
    }
    if get("br_netfilter") == "0" {
        warnings.push("Module br_netfilter non chargé".to_string());
    }
    if get("ip_forward") != "1" {
        warnings.push("net.ipv4.ip_forward désactivé".to_string());
    }
    let mut summary = vec![
        format!("== Configuration : {label}"),
        format!("   {} · {} · noyau {} {}", get("host"), get("os"), get("kernel"), get("arch")),
        format!(
            "   kubeadm {} · kubelet {} · containerd {} · swap {}",
            get("kubeadm_version"),
            get("kubelet_version"),
            get("containerd"),
            get("swap")
        ),
    ];
    for w in &warnings {
        summary.push(format!("== Attention : {w}"));
    }
    map.insert("verdict".into(), json!(verdict));
    map.insert("verdict_label".into(), json!(label));
    map.insert("warnings".into(), json!(warnings));
    update(st, id, |x| x.config = Value::Object(map));
    for l in &summary {
        log(st, id, l);
    }
    Ok(())
}

// Vérifie auprès du master que le nœud existe dans le cluster et qu'il est Ready.
async fn node_ready_in_cluster(st: &AppState, host: &str) -> Result<bool, String> {
    if !valid_name(host) {
        return Err("nom d'hôte inconnu".into());
    }
    let v = master_json(st, &format!("kubectl get node {host} -o json"))
        .await
        .map_err(|_| "nœud introuvable dans le cluster ou master injoignable".to_string())?;
    Ok(v["status"]["conditions"]
        .as_array()
        .map_or(false, |cs| cs.iter().any(|c| c["type"] == "Ready" && c["status"] == "True")))
}

async fn test_node(st: AppState, id: u64) {
    let Some(n) = get_node(&st, id) else { return };
    let mut back = if n.status == "ready" || n.status == "cordoned" {
        n.status.clone()
    } else {
        "idle".to_string()
    };
    update(&st, id, |x| x.status = "testing".into());
    let ok = ssh_capture(&st.key, &n.user, &n.ip, "true").await.is_ok();
    log(&st, id, if ok { "== Connexion SSH OK" } else { "== Échec de la connexion SSH" });
    if ok {
        if let Err(e) = inspect_node(&st, id).await {
            log(&st, id, &format!("== Inspection impossible : {e}"));
        }
    }
    if ok && n.adopt {
        let c = get_node(&st, id).map(|x| x.config).unwrap_or(Value::Null);
        if c["control_plane"] == "yes" && c["admin_conf"] == "yes" {
            log(&st, id, "== Master existant conservé : configuration inchangée");
            back = "ready".to_string();
        } else {
            log(&st, id, "== Ce nœud n'est pas un plan de contrôle Kubernetes complet : ajout refusé");
            back = "failed".to_string();
        }
    }
    if ok && n.role == "worker" {
        let c = get_node(&st, id).map(|x| x.config).unwrap_or(Value::Null);
        if c["verdict"] == "cluster" && c["joined"] == "yes" {
            let host = c["host"].as_str().unwrap_or_default().to_string();
            match node_ready_in_cluster(&st, &host).await {
                Ok(true) => {
                    log(&st, id, "== Worker déjà membre du cluster et Ready : marqué opérationnel");
                    back = "ready".to_string();
                }
                Ok(false) => log(&st, id, "== Worker membre du cluster mais non Ready : non marqué opérationnel"),
                Err(e) => log(&st, id, &format!("== Vérification impossible : {e}")),
            }
        }
    }
    update(&st, id, |x| {
        x.ssh_ok = ok;
        x.status = if ok { back.clone() } else { "failed".to_string() };
    });
}

async fn install_master(st: AppState, id: u64) {
    let Some(n) = get_node(&st, id) else { return };
    update(&st, id, |x| x.status = "running".into());
    log(&st, id, "== Copie du script d'installation");
    if !place_script(&st, &n.user, &n.ip).await {
        update(&st, id, |x| x.status = "failed".into());
        log(&st, id, "== Échec de la copie du script");
        return;
    }
    log(&st, id, "== Installation du master");
    let ok = ssh_stream(&st, id, &n.user, &n.ip, "bash /root/install-k8s.sh master").await;
    update(&st, id, |x| x.status = if ok { "ready".into() } else { "failed".into() });
    log(&st, id, if ok { "== Master prêt" } else { "== Échec de l'installation du master" });
}

async fn install_worker(st: AppState, id: u64, join: String) {
    let Some(n) = get_node(&st, id) else { return };
    update(&st, id, |x| x.status = "running".into());
    if !place_script(&st, &n.user, &n.ip).await {
        update(&st, id, |x| x.status = "failed".into());
        log(&st, id, "== Échec de la copie du script");
        return;
    }
    let quoted = join.replace('\'', "'\\''");
    let cmd = format!("bash /root/install-k8s.sh worker '{quoted}'");
    let ok = ssh_stream(&st, id, &n.user, &n.ip, &cmd).await;
    update(&st, id, |x| x.status = if ok { "ready".into() } else { "failed".into() });
    log(&st, id, if ok { "== Worker prêt" } else { "== Échec de l'installation du worker" });
}

// Ne garde que la commande « kubeadm join » (et ses lignes de continuation « \ »),
// en ignorant les lignes parasites (avertissements, sortie d'autres commandes).
fn clean_join(s: &str) -> Option<String> {
    let lines: Vec<&str> = s.lines().collect();
    let start = lines.iter().position(|l| l.contains("kubeadm join"))?;
    let mut parts = Vec::new();
    for l in &lines[start..] {
        let t = l.trim();
        let cont = t.ends_with('\\');
        parts.push(t.trim_end_matches('\\').trim().to_string());
        if !cont {
            break;
        }
    }
    Some(parts.join(" "))
}

async fn fetch_join(st: &AppState) -> Option<String> {
    let m = master_endpoint(st)?;
    let file = ssh_priv(&st.key, &m.user, &m.ip, "cat /root/join-command.sh")
        .await
        .ok()
        .and_then(|s| clean_join(&s));
    if file.is_some() {
        return file;
    }
    // Master existant (non installé par l'outil) : pas de fichier, on crée un token de join.
    ssh_priv(&st.key, &m.user, &m.ip, "kubeadm token create --print-join-command 2>/dev/null")
        .await
        .ok()
        .and_then(|s| clean_join(&s))
}

async fn install_all(st: AppState) {
    let waiting: Vec<Node> = st
        .inner
        .lock()
        .unwrap()
        .nodes
        .iter()
        .filter(|n| n.status == "waiting")
        .cloned()
        .collect();

    for n in waiting.iter().filter(|n| n.role == "master") {
        if master_endpoint(&st).is_some() {
            update(&st, n.id, |x| x.status = "failed".into());
            log(&st, n.id, "== Ajout d'un master supplémentaire : non supporté dans cette version");
        } else {
            install_master(st.clone(), n.id).await;
        }
    }

    let workers: Vec<u64> = waiting.iter().filter(|n| n.role == "worker").map(|n| n.id).collect();
    if workers.is_empty() {
        return;
    }
    let Some(join) = fetch_join(&st).await else {
        for id in workers {
            update(&st, id, |x| x.status = "idle".into());
            log(&st, id, "== Aucun master prêt : relancez l'installation");
        }
        return;
    };
    let mut handles = Vec::new();
    for id in workers {
        let st2 = st.clone();
        let j = join.clone();
        handles.push(tokio::spawn(async move { install_worker(st2, id, j).await }));
    }
    for h in handles {
        let _ = h.await;
    }
}

async fn cordon_node(st: AppState, id: u64, uncordon: bool) {
    let Some(n) = get_node(&st, id) else { return };
    let Some(m) = master_endpoint(&st) else {
        log(&st, id, "== Aucun master prêt");
        return;
    };
    let cmd = if uncordon {
        format!("kubectl uncordon {}", n.name)
    } else {
        format!(
            "kubectl cordon {0} && kubectl drain {0} --ignore-daemonsets --delete-emptydir-data",
            n.name
        )
    };
    update(&st, id, |x| x.status = "running".into());
    let ok = ssh_stream(&st, id, &m.user, &m.ip, &cmd).await;
    let next = if !uncordon && ok { "cordoned" } else { "ready" };
    update(&st, id, |x| x.status = next.to_string());
}

async fn restart_node(st: AppState, id: u64, prev: String) {
    let Some(n) = get_node(&st, id) else { return };
    update(&st, id, |x| x.status = "rebooting".into());
    log(&st, id, &format!("$ ssh {}@{} systemctl reboot", n.user, n.ip));
    // La coupure SSH est normale pendant un reboot : on ignore le résultat.
    let _ = ssh_priv(&st.key, &n.user, &n.ip, "systemctl reboot").await;
    sleep(Duration::from_secs(90)).await;
    let ok = ssh_capture(&st.key, &n.user, &n.ip, "true").await.is_ok();
    let back = if ok { prev.clone() } else { "failed".to_string() };
    update(&st, id, |x| x.status = back.clone());
    log(
        &st,
        id,
        if ok { "== Nœud de nouveau joignable" } else { "== Nœud injoignable après redémarrage" },
    );
}

async fn renew_join(st: AppState, id: u64) {
    let Some(m) = master_endpoint(&st) else { return };
    let cmd = "kubeadm token create --print-join-command";
    match ssh_priv(&st.key, &m.user, &m.ip, cmd).await {
        Ok(join) => {
            log(&st, id, &format!("$ {cmd}\n{join}"));
            update(&st, id, |x| x.join_cmd = join.clone());
        }
        Err(e) => log(&st, id, &format!("== Erreur : {e}")),
    }
}

async fn remove_worker(st: AppState, id: u64) {
    let Some(n) = get_node(&st, id) else { return };
    if let Some(m) = master_endpoint(&st) {
        let cmd = format!(
            "kubectl drain {0} --ignore-daemonsets --delete-emptydir-data; kubectl delete node {0}",
            n.name
        );
        ssh_stream(&st, id, &m.user, &m.ip, &cmd).await;
    } else {
        log(&st, id, "== Aucun master prêt : drain et suppression du nœud ignorés");
    }
    ssh_stream(&st, id, &n.user, &n.ip, "kubeadm reset -f").await;
    st.inner.lock().unwrap().nodes.retain(|x| x.id != id);
}

async fn verify_cluster(st: AppState, m: Node) {
    log(&st, m.id, "$ kubectl get nodes -o wide");
    ssh_stream(&st, m.id, &m.user, &m.ip, "kubectl get nodes -o wide").await;
}

// ---------- Handlers HTTP ----------

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn state_handler(State(st): State<AppState>) -> Json<Value> {
    snapshot(&st)
}

#[derive(Deserialize)]
struct ClusterReq {
    name: String,
}

async fn set_cluster(State(st): State<AppState>, Json(req): Json<ClusterReq>) -> ApiResult {
    let name = req.name.trim().to_string();
    if !valid_name(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Nom de cluster invalide"));
    }
    st.inner.lock().unwrap().cluster = name;
    Ok(snapshot(&st))
}

#[derive(Deserialize)]
struct AddNodeReq {
    ip: String,
    name: Option<String>,
    role: String,
    user: Option<String>,
    password: Option<String>,
    sudo_password: Option<String>,
    adopt: Option<bool>,
}

async fn add_node(State(st): State<AppState>, Json(req): Json<AddNodeReq>) -> ApiResult {
    let ip = req.ip.trim().to_string();
    if ip.parse::<Ipv4Addr>().is_err() {
        return Err(fail(StatusCode::BAD_REQUEST, "Adresse IP invalide"));
    }
    if req.role != "master" && req.role != "worker" {
        return Err(fail(StatusCode::BAD_REQUEST, "Rôle invalide"));
    }
    let adopt = req.adopt.unwrap_or(false);
    if adopt && req.role != "master" {
        return Err(fail(StatusCode::BAD_REQUEST, "La conservation ne concerne qu'un master"));
    }
    let user = req.user.unwrap_or_default().trim().to_string();
    let user = if user.is_empty() { "root".to_string() } else { user };
    let password = req.password.unwrap_or_default();
    let sudo_password = req.sudo_password.unwrap_or_default();

    let id = {
        let mut g = st.inner.lock().unwrap();
        if g.nodes.iter().any(|n| n.ip == ip) {
            return Err(fail(StatusCode::CONFLICT, "Cette IP est déjà dans le cluster"));
        }
        if req.role == "worker" && !g.nodes.iter().any(|n| n.role == "master") {
            return Err(fail(StatusCode::CONFLICT, "Ajoutez d'abord un master"));
        }
        let id = g.next_id;
        let name = match req.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(n) => n.to_string(),
            None => format!("k8s-{}{}", req.role, id),
        };
        if g.nodes.iter().any(|n| n.name == name) {
            return Err(fail(StatusCode::CONFLICT, "Ce nom d'hôte est déjà utilisé dans le cluster"));
        }
        if !valid_name(&name) {
            return Err(fail(StatusCode::BAD_REQUEST, "Nom d'hôte invalide"));
        }
        g.next_id += 1;
        g.nodes.push(Node {
            id,
            name,
            ip: ip.clone(),
            role: req.role.clone(),
            user: user.clone(),
            status: "testing".into(),
            ssh_ok: false,
            join_cmd: String::new(),
            config: Value::Null,
            adopt,
            log: format!("$ ssh {user}@{ip} true"),
        });
        id
    };
    creds_store().lock().unwrap().insert(ip.clone(), (password, sudo_password));
    let st2 = st.clone();
    tokio::spawn(async move { test_node(st2, id).await });
    Ok(snapshot(&st))
}

#[derive(Deserialize)]
struct AdoptReq {
    adopt: bool,
}

// Active ou désactive la conservation d'un master, puis relance le test (inspection en lecture seule).
async fn adopt_handler(State(st): State<AppState>, Path(id): Path<u64>, Json(req): Json<AdoptReq>) -> ApiResult {
    let n = require_idle(&st, id)?;
    if n.role != "master" {
        return Err(fail(StatusCode::BAD_REQUEST, "La conservation ne concerne qu'un master"));
    }
    update(&st, id, |x| {
        x.adopt = req.adopt;
        x.status = "testing".into();
    });
    let st2 = st.clone();
    tokio::spawn(async move { test_node(st2, id).await });
    Ok(snapshot(&st))
}

// Retire le nœud de l'application uniquement : aucune commande n'est envoyée au nœud.
async fn detach_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    st.inner.lock().unwrap().nodes.retain(|x| x.id != id);
    creds_store().lock().unwrap().remove(&n.ip);
    Ok(snapshot(&st))
}

async fn remove_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    if n.role == "master" {
        return Err(fail(StatusCode::BAD_REQUEST, "Retrait d'un master : non supporté dans cette version"));
    }
    update(&st, id, |x| x.status = "removing".into());
    let st2 = st.clone();
    tokio::spawn(async move { remove_worker(st2, id).await });
    Ok(snapshot(&st))
}

async fn test_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    require_idle(&st, id)?;
    let st2 = st.clone();
    tokio::spawn(async move { test_node(st2, id).await });
    Ok(snapshot(&st))
}

async fn cordon_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    if n.status != "ready" {
        return Err(fail(StatusCode::CONFLICT, "Le nœud doit être opérationnel"));
    }
    let st2 = st.clone();
    tokio::spawn(async move { cordon_node(st2, id, false).await });
    Ok(snapshot(&st))
}

async fn uncordon_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    if n.status != "cordoned" {
        return Err(fail(StatusCode::CONFLICT, "Le nœud n'est pas en maintenance"));
    }
    let st2 = st.clone();
    tokio::spawn(async move { cordon_node(st2, id, true).await });
    Ok(snapshot(&st))
}

async fn restart_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    let prev = if n.status == "failed" { "idle".to_string() } else { n.status.clone() };
    let st2 = st.clone();
    tokio::spawn(async move { restart_node(st2, id, prev).await });
    Ok(snapshot(&st))
}

async fn renew_handler(State(st): State<AppState>, Path(id): Path<u64>) -> ApiResult {
    let n = require_idle(&st, id)?;
    if n.role == "master" {
        return Err(fail(StatusCode::BAD_REQUEST, "Join pour un master : non supporté dans cette version"));
    }
    if master_endpoint(&st).is_none() {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    }
    let st2 = st.clone();
    tokio::spawn(async move { renew_join(st2, id).await });
    Ok(snapshot(&st))
}

async fn install_handler(State(st): State<AppState>) -> ApiResult {
    let queued = {
        let mut g = st.inner.lock().unwrap();
        let mut count = 0;
        for n in g.nodes.iter_mut() {
            if n.status == "idle" && n.ssh_ok {
                // Déjà membre d'un cluster et non conservé : l'installation le réinitialiserait.
                if n.config["verdict"] == "cluster" && !n.adopt {
                    n.status = "failed".into();
                    n.log.push_str("\n== Déjà membre d'un cluster : cochez « master déjà installé » ou retirez-le de l'application");
                    continue;
                }
                n.status = "waiting".into();
                count += 1;
            }
        }
        count
    };
    if queued == 0 {
        return Err(fail(StatusCode::CONFLICT, "Aucun nœud installable : testez la connexion SSH"));
    }
    let st2 = st.clone();
    tokio::spawn(async move { install_all(st2).await });
    Ok(snapshot(&st))
}

// Renvoie la commande join du master (fichier existant, ou token créé à la demande).
// Rien n'est journalisé : le token n'apparaît pas dans les logs.
async fn join_fetch_handler(State(st): State<AppState>) -> ApiResult {
    let join = fetch_join(&st)
        .await
        .ok_or_else(|| fail(StatusCode::CONFLICT, "Aucun master prêt ou commande join introuvable"))?;
    Ok(Json(json!({ "join": join })))
}

async fn verify_handler(State(st): State<AppState>) -> ApiResult {
    let Some(m) = master_endpoint(&st) else {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    };
    let st2 = st.clone();
    tokio::spawn(async move { verify_cluster(st2, m).await });
    Ok(snapshot(&st))
}

// ---------- Espaces de noms (tenants) ----------

static VLOG: OnceLock<Mutex<String>> = OnceLock::new();

fn vlog_store() -> &'static Mutex<String> {
    VLOG.get_or_init(|| Mutex::new(String::new()))
}

fn vlog(line: &str) {
    let mut g = vlog_store().lock().unwrap();
    g.push_str(line);
    g.push('\n');
}

fn kube(cmd: &str) -> String {
    format!("export KUBECONFIG=/etc/kubernetes/admin.conf; {cmd}")
}

async fn master_run(st: &AppState, cmd: &str) -> Result<String, (StatusCode, Json<Value>)> {
    let Some(m) = master_endpoint(st) else {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    };
    ssh_priv(&st.key, &m.user, &m.ip, &kube(cmd))
        .await
        .map_err(|e| fail(StatusCode::BAD_GATEWAY, &e))
}

async fn master_json(st: &AppState, cmd: &str) -> Result<Value, (StatusCode, Json<Value>)> {
    let out = master_run(st, &format!("{cmd} 2>/dev/null")).await?;
    serde_json::from_str(&out).map_err(|_| fail(StatusCode::BAD_GATEWAY, "Réponse kubectl invalide"))
}

// Quantité Kubernetes simple : 2, 500m, 4Gi, 512Mi...
fn valid_quantity(s: &str) -> bool {
    let num_end = s.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(s.len());
    let (num, unit) = s.split_at(num_end);
    !num.is_empty()
        && num.matches('.').count() <= 1
        && matches!(unit, "" | "m" | "Ki" | "Mi" | "Gi" | "M" | "G")
}

// Un espace client ne doit pas écraser un namespace système.
fn tenant_name_ok(s: &str) -> bool {
    valid_name(s) && !s.starts_with("kube-") && s != "default"
}

fn check_quota(cpu: &str, mem: &str, pods: &str) -> Result<(), (StatusCode, Json<Value>)> {
    let pods_ok = !pods.is_empty() && pods.chars().all(|c| c.is_ascii_digit());
    if !valid_quantity(cpu) || !valid_quantity(mem) || !pods_ok {
        return Err(fail(StatusCode::BAD_REQUEST, "Quota invalide (ex. CPU 2, mémoire 4Gi, pods 20)"));
    }
    Ok(())
}

fn quota_manifest(ns: &str, cpu: &str, mem: &str, pods: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "ResourceQuota",
        "metadata": {
            "name": "tenant-quota",
            "namespace": ns,
            "labels": { "kube-installer/tenant": "true" }
        },
        "spec": {
            "hard": {
                "requests.cpu": cpu,
                "limits.cpu": cpu,
                "requests.memory": mem,
                "limits.memory": mem,
                "pods": pods
            }
        }
    })
}

fn tenant_bundle(ns: &str, cpu: &str, mem: &str, pods: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "List",
        "items": [
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": { "name": ns, "labels": { "kube-installer/tenant": "true" } }
            },
            quota_manifest(ns, cpu, mem, pods),
            {
                "apiVersion": "v1",
                "kind": "LimitRange",
                "metadata": { "name": "tenant-defaults", "namespace": ns },
                "spec": { "limits": [ {
                    "type": "Container",
                    "default": { "cpu": "500m", "memory": "512Mi" },
                    "defaultRequest": { "cpu": "100m", "memory": "128Mi" }
                } ] }
            },
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": { "name": "isolate-namespace", "namespace": ns },
                "spec": {
                    "podSelector": {},
                    "policyTypes": ["Ingress"],
                    "ingress": [ { "from": [ { "podSelector": {} } ] } ]
                }
            }
        ]
    })
}

fn apply_cmd(doc: &Value) -> String {
    let body = doc.to_string().replace('\'', "'\\''");
    format!("printf '%s' '{body}' | kubectl apply -f - 2>&1")
}

fn pick(v: &Value, keys: &[&str]) -> Value {
    keys.iter()
        .map(|k| v[*k].clone())
        .find(|x| !x.is_null())
        .unwrap_or(Value::Null)
}

async fn deployments_of(st: &AppState, ns: &str) -> Result<Vec<Value>, (StatusCode, Json<Value>)> {
    let v = master_json(st, &format!("kubectl get deployments -n {ns} -o json")).await?;
    Ok(v["items"].as_array().cloned().unwrap_or_default())
}

#[derive(Deserialize)]
struct TenantReq {
    name: String,
    cpu: String,
    memory: String,
    pods: String,
}

#[derive(Deserialize)]
struct QuotaReq {
    cpu: String,
    memory: String,
    pods: String,
}

#[derive(Deserialize)]
struct ConfirmReq {
    confirm: String,
}

async fn tenants_list(State(st): State<AppState>) -> ApiResult {
    let nss = master_json(&st, "kubectl get namespaces -l kube-installer/tenant=true -o json").await?;
    let quotas = master_json(&st, "kubectl get resourcequota -A -l kube-installer/tenant=true -o json").await?;
    let pods = master_json(&st, "kubectl get pods -A -o json").await?;
    let items = |v: &Value| -> Vec<Value> { v["items"].as_array().cloned().unwrap_or_default() };
    let quota_items = items(&quotas);
    let pod_items = items(&pods);
    let mut out = Vec::new();
    for ns in items(&nss) {
        let name = ns["metadata"]["name"].as_str().unwrap_or_default().to_string();
        let quota = quota_items.iter().find(|q| q["metadata"]["namespace"] == name.as_str());
        let count = pod_items
            .iter()
            .filter(|p| {
                p["metadata"]["namespace"] == name.as_str()
                    && !matches!(p["status"]["phase"].as_str(), Some("Succeeded") | Some("Failed"))
            })
            .count();
        out.push(json!({
            "name": name,
            "created": ns["metadata"]["creationTimestamp"],
            "suspended": ns["metadata"]["labels"]["kube-installer/suspended"] == "true",
            "quota": quota.map(|q| json!({ "hard": q["status"]["hard"], "used": q["status"]["used"] })),
            "pods": count
        }));
    }
    Ok(Json(json!({ "tenants": out })))
}

async fn tenant_create(State(st): State<AppState>, Json(req): Json<TenantReq>) -> ApiResult {
    let name = req.name.trim().to_string();
    let (cpu, mem, pods) = (req.cpu.trim().to_string(), req.memory.trim().to_string(), req.pods.trim().to_string());
    if !tenant_name_ok(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Nom invalide (ni kube-*, ni default)"));
    }
    check_quota(&cpu, &mem, &pods)?;
    let out = master_run(&st, &apply_cmd(&tenant_bundle(&name, &cpu, &mem, &pods))).await?;
    Ok(Json(json!({ "ok": true, "output": out })))
}

async fn tenant_quota(State(st): State<AppState>, Path(name): Path<String>, Json(req): Json<QuotaReq>) -> ApiResult {
    if !tenant_name_ok(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Espace de noms invalide"));
    }
    let (cpu, mem, pods) = (req.cpu.trim().to_string(), req.memory.trim().to_string(), req.pods.trim().to_string());
    check_quota(&cpu, &mem, &pods)?;
    let out = master_run(&st, &apply_cmd(&quota_manifest(&name, &cpu, &mem, &pods))).await?;
    Ok(Json(json!({ "ok": true, "output": out })))
}

async fn tenant_suspend(State(st): State<AppState>, Path(name): Path<String>) -> ApiResult {
    if !tenant_name_ok(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Espace de noms invalide"));
    }
    let mut cmds = Vec::new();
    for d in deployments_of(&st, &name).await? {
        let dn = d["metadata"]["name"].as_str().unwrap_or_default().to_string();
        let r = d["spec"]["replicas"].as_u64().unwrap_or(1);
        if r > 0 && valid_name(&dn) {
            cmds.push(format!(
                "kubectl annotate deployment {dn} -n {name} kube-installer/replicas={r} --overwrite && kubectl scale deployment {dn} -n {name} --replicas=0"
            ));
        }
    }
    cmds.push(format!("kubectl label namespace {name} kube-installer/suspended=true --overwrite"));
    let out = master_run(&st, &cmds.join(" ; ")).await?;
    Ok(Json(json!({ "ok": true, "output": out })))
}

async fn tenant_resume(State(st): State<AppState>, Path(name): Path<String>) -> ApiResult {
    if !tenant_name_ok(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Espace de noms invalide"));
    }
    let mut cmds = Vec::new();
    for d in deployments_of(&st, &name).await? {
        let dn = d["metadata"]["name"].as_str().unwrap_or_default().to_string();
        if let Some(r) = d["metadata"]["annotations"]["kube-installer/replicas"].as_str() {
            if valid_name(&dn) && r.chars().all(|c| c.is_ascii_digit()) {
                cmds.push(format!(
                    "kubectl scale deployment {dn} -n {name} --replicas={r} && kubectl annotate deployment {dn} -n {name} kube-installer/replicas-"
                ));
            }
        }
    }
    cmds.push(format!("kubectl label namespace {name} kube-installer/suspended-"));
    let out = master_run(&st, &cmds.join(" ; ")).await?;
    Ok(Json(json!({ "ok": true, "output": out })))
}

async fn tenant_delete(State(st): State<AppState>, Path(name): Path<String>, Json(req): Json<ConfirmReq>) -> ApiResult {
    if !tenant_name_ok(&name) {
        return Err(fail(StatusCode::BAD_REQUEST, "Espace de noms invalide"));
    }
    if req.confirm != name {
        return Err(fail(StatusCode::BAD_REQUEST, "Confirmation incorrecte : tapez le nom de l'espace"));
    }
    let out = master_run(&st, &format!("kubectl delete namespace {name} --wait=false")).await?;
    Ok(Json(json!({ "ok": true, "output": out })))
}

// ---------- vclusters ----------

async fn run_task(key: String, user: String, ip: String, cmd: String) {
    match ssh_priv(&key, &user, &ip, &kube(&cmd)).await {
        Ok(out) => {
            for line in out.lines() {
                vlog(line);
            }
            vlog("== Terminé");
        }
        Err(e) => {
            for line in e.lines() {
                vlog(line);
            }
            vlog("== Échec");
        }
    }
}

async fn vcluster_list(State(st): State<AppState>) -> ApiResult {
    let out = master_run(
        &st,
        "command -v vcluster >/dev/null 2>&1 || { echo MISSING; exit 0; }; vcluster list --output json 2>/dev/null",
    )
    .await?;
    if out.starts_with("MISSING") {
        return Ok(Json(json!({ "installed": false, "vclusters": [] })));
    }
    let v: Value = serde_json::from_str(&out).unwrap_or(json!([]));
    let arr: Vec<Value> = match v.as_array() {
        Some(a) => a.clone(),
        None => v["vclusters"].as_array().cloned().unwrap_or_default(),
    };
    let list: Vec<Value> = arr
        .iter()
        .map(|x| {
            json!({
                "name": pick(x, &["Name", "name"]),
                "namespace": pick(x, &["Namespace", "namespace"]),
                "status": pick(x, &["Status", "status"]),
                "version": pick(x, &["Version", "version"])
            })
        })
        .collect();
    Ok(Json(json!({ "installed": true, "vclusters": list })))
}

async fn vcluster_install(State(st): State<AppState>) -> ApiResult {
    let Some(m) = master_endpoint(&st) else {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    };
    vlog("== Installation de la CLI vcluster sur le master");
    let cmd = "curl -fsSL -o /usr/local/bin/vcluster https://github.com/loft-sh/vcluster/releases/latest/download/vcluster-linux-amd64 && chmod 755 /usr/local/bin/vcluster && /usr/local/bin/vcluster --version".to_string();
    tokio::spawn(run_task(st.key.clone(), m.user.clone(), m.ip.clone(), cmd));
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct VclusterReq {
    name: String,
    namespace: String,
}

async fn vcluster_create(State(st): State<AppState>, Json(req): Json<VclusterReq>) -> ApiResult {
    let name = req.name.trim().to_string();
    let ns = req.namespace.trim().to_string();
    if !valid_name(&name) || !valid_name(&ns) {
        return Err(fail(StatusCode::BAD_REQUEST, "Nom ou namespace invalide"));
    }
    let Some(m) = master_endpoint(&st) else {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    };
    vlog(&format!("== Création du vcluster {name} dans le namespace {ns}"));
    let cmd = format!("vcluster create {name} -n {ns} --connect=false");
    tokio::spawn(run_task(st.key.clone(), m.user.clone(), m.ip.clone(), cmd));
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct VcAction {
    action: String,
    name: String,
    namespace: String,
    confirm: Option<String>,
}

async fn vcluster_action(State(st): State<AppState>, Json(req): Json<VcAction>) -> ApiResult {
    let name = req.name.trim().to_string();
    let ns = req.namespace.trim().to_string();
    if !valid_name(&name) || !valid_name(&ns) {
        return Err(fail(StatusCode::BAD_REQUEST, "Nom ou namespace invalide"));
    }
    let sub = match req.action.as_str() {
        "pause" => "pause",
        "resume" => "resume",
        "delete" => {
            if req.confirm.as_deref() != Some(name.as_str()) {
                return Err(fail(StatusCode::BAD_REQUEST, "Confirmation incorrecte : tapez le nom du vcluster"));
            }
            "delete"
        }
        _ => return Err(fail(StatusCode::BAD_REQUEST, "Action invalide")),
    };
    let Some(m) = master_endpoint(&st) else {
        return Err(fail(StatusCode::CONFLICT, "Aucun master prêt"));
    };
    vlog(&format!("== vcluster {sub} {name} ({ns})"));
    let cmd = format!("vcluster {sub} {name} -n {ns}");
    tokio::spawn(run_task(st.key.clone(), m.user.clone(), m.ip.clone(), cmd));
    Ok(Json(json!({ "ok": true })))
}

async fn vlog_handler() -> Json<Value> {
    Json(json!({ "log": vlog_store().lock().unwrap().clone() }))
}

async fn logo() -> impl axum::response::IntoResponse {
    ([(axum::http::header::CONTENT_TYPE, "image/svg+xml")], include_str!("../static/logo.svg"))
}

#[tokio::main]
async fn main() {
    let key = std::env::var("KEY_PATH").unwrap_or_else(|_| "/root/.ssh/k8s_lab".into());
    let script = std::env::var("SCRIPT_PATH")
        .unwrap_or_else(|_| "/opt/kube-installer/scripts/install-k8s.sh".into());
    let listen = std::env::var("LISTEN").unwrap_or_else(|_| "0.0.0.0:8080".into());

    let st = AppState {
        inner: Arc::new(Mutex::new(Inner {
            cluster: "lab-vmware".into(),
            next_id: 1,
            nodes: Vec::new(),
        })),
        key,
        script,
    };

    let app = Router::new()
        .route("/", get(index))
        .route("/logo.svg", get(logo))
        .route("/api/state", get(state_handler))
        .route("/api/cluster", post(set_cluster))
        .route("/api/nodes", post(add_node))
        .route("/api/nodes/:id", delete(remove_handler))
        .route("/api/nodes/:id/test", post(test_handler))
        .route("/api/nodes/:id/cordon", post(cordon_handler))
        .route("/api/nodes/:id/uncordon", post(uncordon_handler))
        .route("/api/nodes/:id/restart", post(restart_handler))
        .route("/api/nodes/:id/join", post(renew_handler))
        .route("/api/nodes/:id/adopt", post(adopt_handler))
        .route("/api/nodes/:id/detach", post(detach_handler))
        .route("/api/install", post(install_handler))
        .route("/api/verify", post(verify_handler))
        .route("/api/join", post(join_fetch_handler))
        .route("/api/tenants", get(tenants_list).post(tenant_create))
        .route("/api/tenants/:name/quota", post(tenant_quota))
        .route("/api/tenants/:name/suspend", post(tenant_suspend))
        .route("/api/tenants/:name/resume", post(tenant_resume))
        .route("/api/tenants/:name/delete", post(tenant_delete))
        .route("/api/vclusters", get(vcluster_list).post(vcluster_create))
        .route("/api/vclusters/install", post(vcluster_install))
        .route("/api/vclusters/action", post(vcluster_action))
        .route("/api/vclusters/log", get(vlog_handler))
        .with_state(st);

    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .expect("impossible d'écouter sur LISTEN");
    println!("kube-installer sur http://{listen}");
    axum::serve(listener, app).await.expect("erreur serveur");
}
