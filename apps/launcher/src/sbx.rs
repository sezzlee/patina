use std::{
    collections::{HashMap, HashSet},
    env,
    ffi::OsString,
    os::unix::fs::FileTypeExt,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use async_trait::async_trait;
use patina_execution::workspace::MAX_WORKSPACE_BYTES;
use serde::Deserialize;
use tempfile::TempDir;
use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::Mutex,
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    backend::{Backend, BackendError, BoxSpec, InventoryBox, RunnerIo, RunningBox},
    config::{Deployment, TemplateDigest},
    lease::owned_id,
    network::resolve_public,
};

const CLI_TIMEOUT: Duration = Duration::from_secs(10);
const CREATE_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_OUTPUT: u64 = 1024 * 1024;
const MIN_MEMORY_MIB: u32 = 512;
// The image follows. Retained session boxes are replaced when this text changes.
const KIT: &str = "schemaVersion: \"2\"\nkind: sandbox\nname: patina-shell\nsandbox:\n  entrypoint: [bash]\n  image: ";
// sbx lists images it assembled from registry kits under this name and may remove them.
const ASSEMBLED_KITS: &str = "docker.io/library/sandbox-kit-assembled";
const CANARY: &str = "patina-canary.invalid:443";
const ENVIRONMENT: &[&str] = &[
    "HOME",
    "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_RUNTIME_DIR",
    "XDG_STATE_HOME",
    "SANDBOXES_STORAGE_ROOT",
];

#[derive(Debug, Error)]
pub(crate) enum SbxError {
    #[error("dedicated sandbox daemon is unavailable")]
    Daemon,
    #[error("sandbox CLI could not be run")]
    Io(#[from] std::io::Error),
    #[error("sandbox CLI timed out")]
    Timeout,
    #[error("sandbox CLI returned an unexpected response")]
    Response,
    #[error("the approved sandbox template is not loaded")]
    Template,
    #[error("sandbox network policy could not be verified")]
    Policy,
    #[error("sbx setting ssh.agentForwardingEnabled must be false")]
    SshForwarding,
}

struct Runner {
    pending: Option<RunnerIo>,
    waiting: bool,
    network_hosts: Vec<String>,
    stop: CancellationToken,
    monitor: JoinHandle<()>,
}

pub(crate) struct SbxBackend {
    binary: PathBuf,
    socket: PathBuf,
    prefix: String,
    environment: Vec<(&'static str, OsString)>,
    runners: Mutex<HashMap<String, Runner>>,
    cli_timeout: Duration,
}

impl SbxBackend {
    pub fn new(binary: PathBuf, socket: PathBuf, deployment: &Deployment) -> Self {
        Self {
            binary,
            socket,
            prefix: deployment.box_prefix(),
            environment: ENVIRONMENT
                .iter()
                .filter_map(|&key| env::var_os(key).map(|value| (key, value)))
                .collect(),
            runners: Mutex::default(),
            cli_timeout: CLI_TIMEOUT,
        }
    }

    pub async fn preflight(&self) -> Result<(), SbxError> {
        self.require_socket()?;
        let status = self
            .run(&["daemon", "status", "--json"], self.cli_timeout)
            .await?;
        let status: DaemonStatus = json(status.success()?)?;
        if status.status != "running" || status.socket != self.socket {
            return Err(SbxError::Daemon);
        }
        let version = self.run(&["version", "--json"], self.cli_timeout).await?;
        let version: SbxVersion = json(version.success()?)?;
        if ![version.client, version.server]
            .iter()
            .all(|endpoint| matches!(endpoint.version.as_str(), "0.54.1" | "v0.54.1"))
        {
            return Err(SbxError::Response);
        }
        // Turning this on needs a daemon restart, which also restarts the launcher.
        let forwarding = self
            .run(
                &["settings", "get", "ssh.agentForwardingEnabled", "--json"],
                self.cli_timeout,
            )
            .await?;
        let forwarding: BooleanSetting = json(forwarding.success()?)?;
        if forwarding.value {
            return Err(SbxError::SshForwarding);
        }
        self.verify_global().await
    }

    fn require_socket(&self) -> Result<(), SbxError> {
        std::fs::symlink_metadata(&self.socket)
            .ok()
            .filter(|metadata| metadata.file_type().is_socket())
            .map(|_| ())
            .ok_or(SbxError::Daemon)
    }

    fn workspace_command(&self, name: &str, mode: &str) -> Result<Command, BackendError> {
        if owned_id(&self.prefix, name).is_none() {
            return Err(BackendError::Workspace);
        }
        let mut args = vec!["exec"];
        if mode == "--workspace-import" {
            args.push("--interactive");
        }
        args.extend([
            "--user",
            "agent",
            "--workdir",
            "/home/run",
            name,
            "/usr/local/bin/patina-runner",
            mode,
        ]);
        self.command(&args).map_err(|_| BackendError::Workspace)
    }

    fn command(&self, args: &[&str]) -> Result<Command, SbxError> {
        self.require_socket()?;
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .envs(self.environment.iter().map(|(key, value)| (key, value)))
            .env("PATH", "/usr/bin:/bin")
            .env("SBX_NO_TELEMETRY", "1")
            .args(args)
            .current_dir("/")
            .stderr(Stdio::null())
            .kill_on_drop(true);
        Ok(command)
    }

    async fn run(&self, args: &[&str], limit: Duration) -> Result<CliOutput, SbxError> {
        let mut child = self
            .command(args)?
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdout = child.stdout.take().ok_or(SbxError::Response)?;
        let result = timeout(limit, async {
            let mut data = Vec::new();
            stdout.take(MAX_OUTPUT + 1).read_to_end(&mut data).await?;
            if u64::try_from(data.len()).map_err(|_| SbxError::Response)? > MAX_OUTPUT {
                return Err(SbxError::Response);
            }
            Ok(CliOutput {
                status: child.wait().await?,
                stdout: data,
            })
        })
        .await;
        match result {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(error)) => {
                let _ = child.start_kill();
                Err(error)
            }
            Err(_) => {
                let _ = child.start_kill();
                Err(SbxError::Timeout)
            }
        }
    }

    async fn verify_global(&self) -> Result<(), SbxError> {
        let ((), ()) = tokio::try_join!(self.verify_rules(None, &[]), self.verify_canary(None))?;
        Ok(())
    }

    async fn verify_isolation(&self, name: &str, hosts: &[String]) -> Result<(), SbxError> {
        let ((), (), ()) = tokio::try_join!(
            self.verify_global(),
            self.verify_rules(Some(name), hosts),
            self.verify_canary(Some(name)),
        )?;
        Ok(())
    }

    async fn verify_rules(&self, name: Option<&str>, hosts: &[String]) -> Result<(), SbxError> {
        let mut args = vec!["policy", "ls", "--json"];
        args.extend(name);
        let output = self.run(&args, self.cli_timeout).await?;
        let policy: PolicyRules = json(output.success()?)?;
        if policy.organization_unavailable || policy.governance_blocked {
            return Err(SbxError::Policy);
        }
        let mut remaining: HashSet<_> = hosts.iter().map(|host| format!("{host}:443")).collect();
        // Filesystem allows are harmless here because the launcher mounts no host paths.
        if !policy.rules.iter().all(|rule| {
            let allowed_decision = match rule.decision.as_str() {
                "deny" => true,
                "allow" => match rule.resource_type.as_str() {
                    "filesystem:read" | "filesystem:write" => true,
                    "network" => match rule.resources.as_slice() {
                        [resource] => remaining.remove(resource),
                        _ => false,
                    },
                    _ => false,
                },
                _ => false,
            };
            allowed_decision
                && !rule.resource_type.is_empty()
                && !rule.resources.is_empty()
                && rule.resources.iter().all(|item| !item.is_empty())
        }) || !remaining.is_empty()
        {
            return Err(SbxError::Policy);
        }
        Ok(())
    }

    async fn verify_canary(&self, name: Option<&str>) -> Result<(), SbxError> {
        let mut args = vec!["policy", "check", "network", "--json"];
        if let Some(name) = name {
            args.extend(["--sandbox", name]);
        }
        args.push(CANARY);
        let output = self.run(&args, self.cli_timeout).await?;
        let answer: PolicyCheck = json(&output.stdout)?;
        let expected_denial = matches!(
            (name, answer.deny_kind.as_str()),
            (_, "implicit") | (Some(_), "explicit")
        );
        if output.status.code() != Some(1)
            || answer.allowed
            || answer.action != "net:connect:tcp"
            || answer.target != CANARY
            || answer.governance.blocked
            || answer.governance.organization_unavailable
            || !expected_denial
        {
            return Err(SbxError::Policy);
        }
        Ok(())
    }

    // sbx pins a kit image only by tag, so the tag is looked up from the approved digest each time.
    async fn template_image(&self, digest: &TemplateDigest) -> Result<String, SbxError> {
        let output = self
            .run(&["template", "ls", "--json"], self.cli_timeout)
            .await?;
        let templates: Vec<LoadedTemplate> = json(output.success()?)?;
        templates
            .into_iter()
            .find(|template| {
                template.digest == digest.as_str() && template.repository != ASSEMBLED_KITS
            })
            .map(|template| format!("{}:{}", template.repository, template.tag))
            .ok_or(SbxError::Template)
    }

    async fn create_box(&self, spec: &BoxSpec, waiting: bool) -> Result<RunningBox, SbxError> {
        let shape = &spec.shape;
        if owned_id(&self.prefix, &spec.name).is_none()
            || Self::rounded(shape.cpu_millis, shape.memory_mib)
                != Some((shape.cpu_millis, shape.memory_mib))
            || (waiting && !spec.network_hosts.is_empty())
        {
            return Err(SbxError::Response);
        }
        self.verify_global().await?;
        if !spec.network_hosts.is_empty() && !resolve_public(&spec.network_hosts).await {
            return Err(SbxError::Policy);
        }
        let kit = local_kit(&self.template_image(&shape.template).await?)?;
        let kit_path = kit.path().to_str().ok_or(SbxError::Response)?;
        let cpus = (shape.cpu_millis / 1000).to_string();
        let memory = format!("{}m", shape.memory_mib);
        let mut args = vec![
            "create",
            kit_path,
            "--pull",
            "never",
            "--name",
            &spec.name,
            "--cpus",
            &cpus,
            "--memory",
            &memory,
            "--skills",
            "off",
            "--no-progress",
            "--no-input",
        ];
        if spec.network_hosts.is_empty() {
            args.extend(["--deny-network", "**"]);
        }
        self.run(&args, CREATE_TIMEOUT).await?.success()?;
        if !spec.network_hosts.is_empty() {
            self.allow_hosts(&spec.name, &spec.network_hosts).await?;
        }
        self.verify_isolation(&spec.name, &spec.network_hosts)
            .await?;
        self.start_runner(spec, waiting).await
    }

    async fn promote_box(&self, spec: &BoxSpec) -> Result<(), SbxError> {
        let name = &spec.name;
        let hosts = &spec.network_hosts;
        // A waiting box must still have zero allows before changing its rules.
        self.verify_isolation(name, &[]).await?;
        if !hosts.is_empty() {
            if !resolve_public(hosts).await {
                return Err(SbxError::Policy);
            }
            self.run(
                &[
                    "policy",
                    "rm",
                    "network",
                    "--sandbox",
                    name,
                    "--resource",
                    "**",
                    "--no-input",
                ],
                self.cli_timeout,
            )
            .await?
            .success()?;
            self.allow_hosts(name, hosts).await?;
            self.verify_isolation(name, hosts).await?;
        }
        self.activate_runner(name, hosts).await
    }

    async fn activate_runner(&self, name: &str, hosts: &[String]) -> Result<(), SbxError> {
        let mut runners = self.runners.lock().await;
        let runner = runners
            .get_mut(name)
            .filter(|runner| runner.waiting)
            .ok_or(SbxError::Response)?;
        let io = runner.pending.as_mut().ok_or(SbxError::Response)?;
        timeout(self.cli_timeout, io.stdin.write_all(&[1]))
            .await
            .map_err(|_| SbxError::Timeout)??;
        runner.network_hosts = hosts.to_vec();
        runner.waiting = false;
        Ok(())
    }

    async fn allow_hosts(&self, name: &str, hosts: &[String]) -> Result<(), SbxError> {
        timeout(CREATE_TIMEOUT, async {
            for host in hosts {
                self.run(
                    &[
                        "policy",
                        "allow",
                        "network",
                        "--sandbox",
                        name,
                        &format!("{host}:443"),
                        "--no-input",
                    ],
                    self.cli_timeout,
                )
                .await?
                .success()?;
            }
            Ok(())
        })
        .await
        .map_err(|_| SbxError::Timeout)?
    }

    async fn start_runner(&self, spec: &BoxSpec, waiting: bool) -> Result<RunningBox, SbxError> {
        let name = &spec.name;
        let mut args: Vec<&str> = vec![
            "exec",
            "--interactive",
            "--user",
            "root",
            "--workdir",
            "/home/run",
            name,
            "/usr/local/bin/patina-runner",
        ];
        if waiting {
            args.push("--wait-for-lease");
        }
        let mut child = self
            .command(&args)?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut pending = RunnerIo {
            stdin: Box::new(child.stdin.take().ok_or(SbxError::Response)?),
            stdout: Box::new(child.stdout.take().ok_or(SbxError::Response)?),
        };
        if waiting {
            let ready = timeout(self.cli_timeout, pending.stdout.read_u8())
                .await
                .map_err(|_| SbxError::Timeout)??;
            if ready != 1 {
                return Err(SbxError::Response);
            }
        }
        let exited = CancellationToken::new();
        let signal = exited.clone().drop_guard();
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let monitor = tokio::spawn(async move {
            let _signal = signal;
            tokio::select! {
                _ = child.wait() => {}
                () = stopping.cancelled() => { let _ = child.start_kill(); }
            }
        });
        self.runners.lock().await.insert(
            name.clone(),
            Runner {
                pending: Some(pending),
                waiting,
                network_hosts: spec.network_hosts.clone(),
                stop,
                monitor,
            },
        );
        Ok(RunningBox { exited })
    }

    fn rounded(cpu_millis: u32, memory_mib: u32) -> Option<(u32, u32)> {
        if cpu_millis == 0 || memory_mib == 0 {
            return None;
        }
        let cpu_millis = cpu_millis.div_ceil(1000).checked_mul(1000)?;
        Some((cpu_millis, memory_mib.max(MIN_MEMORY_MIB)))
    }

    async fn sbx_inventory(&self) -> Result<Vec<SandboxEntry>, SbxError> {
        let output = self.run(&["ls", "--json"], self.cli_timeout).await?;
        let entries: Vec<SandboxEntry> = json(output.success()?)?;
        let mut names = HashSet::with_capacity(entries.len());
        for SandboxEntry { name, .. } in &entries {
            if name.is_empty()
                || !name
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                || !names.insert(name)
            {
                return Err(SbxError::Response);
            }
        }
        Ok(entries)
    }

    async fn disconnect_runner(&self, name: &str) {
        let runner = self.runners.lock().await.remove(name);
        if let Some(Runner { stop, monitor, .. }) = runner {
            stop.cancel();
            let _ = monitor.await;
        }
    }
}

#[async_trait]
impl Backend for SbxBackend {
    fn resources(&self, cpu_millis: u32, memory_mib: u32) -> Option<(u32, u32)> {
        Self::rounded(cpu_millis, memory_mib)
    }

    async fn create(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        self.create_box(spec, false).await.map_err(|error| {
            tracing::warn!(outcome = %error, "sandbox create failed");
            match error {
                SbxError::Policy => BackendError::Policy,
                _ => BackendError::Create,
            }
        })
    }

    fn policy_domain(&self) -> &str {
        KIT
    }

    async fn restart(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        if !self.is_stopped(&spec.name).await? {
            return Err(BackendError::Create);
        }
        let hosts = &spec.network_hosts;
        if !hosts.is_empty() && !resolve_public(hosts).await {
            return Err(BackendError::Policy);
        }
        self.verify_isolation(&spec.name, hosts)
            .await
            .map_err(|_| BackendError::Policy)?;
        let running = self
            .start_runner(spec, true)
            .await
            .map_err(|_| BackendError::Create)?;
        self.verify_isolation(&spec.name, hosts)
            .await
            .map_err(|_| BackendError::Policy)?;
        self.activate_runner(&spec.name, hosts)
            .await
            .map_err(|_| BackendError::Create)?;
        Ok(running)
    }

    async fn stop(&self, name: &str) -> Result<(), BackendError> {
        if owned_id(&self.prefix, name).is_none() {
            return Err(BackendError::Remove);
        }
        self.disconnect_runner(name).await;
        self.run(&["stop", name], self.cli_timeout)
            .await
            .map_err(|_| BackendError::Remove)?
            .success()
            .map_err(|_| BackendError::Remove)?;
        if self.is_stopped(name).await? {
            Ok(())
        } else {
            Err(BackendError::Remove)
        }
    }

    async fn prewarm(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        self.create_box(spec, true).await.map_err(|error| {
            tracing::warn!(outcome = %error, "warm sandbox creation failed");
            BackendError::Create
        })
    }

    async fn promote(&self, spec: &BoxSpec) -> Result<(), BackendError> {
        self.promote_box(spec).await.map_err(|error| {
            tracing::warn!(outcome = %error, "warm sandbox promotion failed");
            BackendError::Policy
        })
    }
    async fn attach(&self, name: &str) -> Result<RunnerIo, BackendError> {
        if owned_id(&self.prefix, name).is_none() {
            return Err(BackendError::Attach);
        }
        let hosts = self
            .runners
            .lock()
            .await
            .get(name)
            .filter(|runner| !runner.waiting)
            .map(|runner| runner.network_hosts.clone())
            .ok_or(BackendError::Attach)?;
        if !hosts.is_empty() && !resolve_public(&hosts).await {
            return Err(BackendError::Policy);
        }
        self.verify_isolation(name, &hosts).await.map_err(|error| {
            tracing::warn!(outcome = %error, "sandbox attachment policy check failed");
            BackendError::Policy
        })?;
        self.runners
            .lock()
            .await
            .get_mut(name)
            .and_then(|runner| runner.pending.take())
            .ok_or(BackendError::Attach)
    }

    async fn import_workspace(&self, name: &str, archive: &[u8]) -> Result<(), BackendError> {
        let mut child = self
            .workspace_command(name, "--workspace-import")?
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .map_err(|_| BackendError::Workspace)?;
        let mut stdin = child.stdin.take().ok_or(BackendError::Workspace)?;
        let result = timeout(Duration::from_secs(60), async {
            stdin.write_all(archive).await?;
            drop(stdin);
            child.wait().await
        })
        .await;
        match result {
            Ok(Ok(status)) if status.success() => Ok(()),
            _ => Err(BackendError::Workspace),
        }
    }

    async fn export_workspace(&self, name: &str) -> Result<Vec<u8>, BackendError> {
        let mut child = self
            .workspace_command(name, "--workspace-export")?
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| BackendError::Workspace)?;
        let stdout = child.stdout.take().ok_or(BackendError::Workspace)?;
        timeout(Duration::from_secs(60), async {
            let mut archive = Vec::new();
            let limit =
                u64::try_from(MAX_WORKSPACE_BYTES + 1).map_err(|_| BackendError::Workspace)?;
            stdout
                .take(limit)
                .read_to_end(&mut archive)
                .await
                .map_err(|_| BackendError::Workspace)?;
            if archive.len() > MAX_WORKSPACE_BYTES {
                return Err(BackendError::WorkspaceLimit);
            }
            if !child.wait().await.is_ok_and(|status| status.success()) {
                return Err(BackendError::Workspace);
            }
            Ok(archive)
        })
        .await
        .map_err(|_| BackendError::Workspace)?
    }

    async fn inventory(&self) -> Result<Vec<InventoryBox>, BackendError> {
        self.sbx_inventory()
            .await
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| InventoryBox {
                        name: entry.name,
                        stopped: entry.status.as_deref() == Some("stopped"),
                    })
                    .collect()
            })
            .map_err(|_| BackendError::Inventory)
    }

    async fn remove(&self, name: &str) -> Result<(), BackendError> {
        if owned_id(&self.prefix, name).is_none() {
            return Err(BackendError::Remove);
        }
        self.disconnect_runner(name).await;
        let _ = self
            .run(&["rm", "--force", "--no-input", name], self.cli_timeout)
            .await;
        match self.sbx_inventory().await {
            Ok(entries) if !entries.iter().any(|entry| entry.name == name) => Ok(()),
            _ => Err(BackendError::Remove),
        }
    }
}

struct CliOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
}

impl CliOutput {
    fn success(&self) -> Result<&[u8], SbxError> {
        self.status
            .success()
            .then_some(self.stdout.as_slice())
            .ok_or(SbxError::Response)
    }
}

fn local_kit(image: &str) -> Result<TempDir, SbxError> {
    let directory = tempfile::Builder::new().prefix("patina-shell-").tempdir()?;
    let image = serde_json::to_string(image).map_err(|_| SbxError::Response)?;
    std::fs::write(
        directory.path().join("spec.yaml"),
        format!("{KIT}{image}\n"),
    )?;
    Ok(directory)
}

fn json<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, SbxError> {
    serde_json::from_slice(bytes).map_err(|_| SbxError::Response)
}

#[derive(Deserialize)]
struct LoadedTemplate {
    repository: String,
    tag: String,
    digest: String,
}

#[derive(Deserialize)]
struct BooleanSetting {
    value: bool,
}

#[derive(Deserialize)]
struct DaemonStatus {
    status: String,
    socket: PathBuf,
}

#[derive(Deserialize)]
struct SbxVersion {
    client: EndpointVersion,
    server: EndpointVersion,
}

#[derive(Deserialize)]
struct EndpointVersion {
    version: String,
}

#[derive(Deserialize)]
struct SandboxEntry {
    name: String,
    status: Option<String>,
}

#[derive(Deserialize)]
struct PolicyRules {
    rules: Vec<PolicyRule>,
    #[serde(default)]
    organization_unavailable: bool,
    #[serde(default)]
    governance_blocked: bool,
}

#[derive(Deserialize)]
struct PolicyRule {
    decision: String,
    resource_type: String,
    resources: Vec<String>,
}

#[derive(Deserialize)]
struct PolicyCheck {
    allowed: bool,
    action: String,
    target: String,
    deny_kind: String,
    #[serde(default)]
    governance: CheckGovernance,
}

#[derive(Default, Deserialize)]
struct CheckGovernance {
    #[serde(default)]
    blocked: bool,
    #[serde(default)]
    organization_unavailable: bool,
}

#[cfg(test)]
mod tests;
