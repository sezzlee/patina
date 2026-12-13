#[cfg(test)]
use std::collections::HashMap;

use async_trait::async_trait;
use thiserror::Error;
#[cfg(not(test))]
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(test)]
use tokio::{
    io::{AsyncRead, AsyncWrite, duplex, split},
    sync::Mutex,
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use crate::config::TemplateDigest;

// Inventory gives us names only, so charge an orphan for the standard executor box.
pub(crate) const DEFAULT_BOX_RESOURCES: (u32, u32) = (1000, 1024);

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct BoxShape {
    pub template: TemplateDigest,
    pub cpu_millis: u32,
    pub memory_mib: u32,
}

pub(crate) struct BoxSpec {
    pub name: String,
    pub shape: BoxShape,
    pub network_hosts: Vec<String>,
}

pub(crate) struct RunningBox {
    pub exited: CancellationToken,
}

pub(crate) struct RunnerIo {
    pub stdin: Box<dyn AsyncWrite + Unpin + Send>,
    pub stdout: Box<dyn AsyncRead + Unpin + Send>,
}

pub(crate) struct InventoryBox {
    pub name: String,
    pub stopped: bool,
}

#[derive(Debug, Error)]
pub(crate) enum BackendError {
    #[error("box creation failed")]
    Create,
    #[error("could not open runner stdio")]
    Attach,
    #[error("box inventory failed")]
    Inventory,
    #[error("box removal failed")]
    Remove,
    #[cfg(test)]
    #[error("box removal timed out with an unknown outcome")]
    RemovalTimeout,
    #[error("sandbox network policy could not be verified")]
    Policy,
    #[error("sandbox workspace transfer failed")]
    Workspace,
    #[error("sandbox workspace exceeds its size limit")]
    WorkspaceLimit,
}

#[async_trait]
pub(crate) trait Backend: Send + Sync {
    fn resources(&self, cpu_millis: u32, memory_mib: u32) -> Option<(u32, u32)>;

    // Calls are bounded by the backend. Once create settles, remove must be able
    // to reconcile its effects, including after a failed or ambiguous create.
    async fn create(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError>;
    fn policy_domain(&self) -> &str;
    async fn restart(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError>;
    async fn stop(&self, name: &str) -> Result<(), BackendError>;
    async fn is_stopped(&self, name: &str) -> Result<bool, BackendError> {
        Ok(self
            .inventory()
            .await?
            .iter()
            .any(|box_| box_.name == name && box_.stopped))
    }
    async fn prewarm(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError>;
    async fn promote(&self, spec: &BoxSpec) -> Result<(), BackendError>;
    // A dropped attach future must leave any partial start reconcilable by name.
    async fn attach(&self, name: &str) -> Result<RunnerIo, BackendError>;
    async fn import_workspace(&self, name: &str, archive: &[u8]) -> Result<(), BackendError>;
    async fn export_workspace(&self, name: &str) -> Result<Vec<u8>, BackendError>;
    async fn inventory(&self) -> Result<Vec<InventoryBox>, BackendError>;
    async fn list(&self) -> Result<Vec<String>, BackendError> {
        Ok(self
            .inventory()
            .await?
            .into_iter()
            .map(|box_| box_.name)
            .collect())
    }
    // Success means the named box is confirmed absent, including if already gone.
    async fn remove(&self, name: &str) -> Result<(), BackendError>;
}

#[cfg(test)]
struct FakeBox {
    _spec: Option<BoxSpec>,
    exited: CancellationToken,
    runner: Option<JoinHandle<()>>,
    workspace: Vec<u8>,
    stopped: bool,
}

#[derive(Default)]
#[cfg(test)]
pub(crate) struct FakeBackend {
    boxes: Mutex<HashMap<String, FakeBox>>,
    #[cfg(test)]
    pub faults: FakeFaults,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct FakeFaults {
    pub create_gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
    pub fail_create: bool,
    pub fail_list: std::sync::atomic::AtomicBool,
    pub list_calls: std::sync::atomic::AtomicUsize,
    pub removes: Mutex<std::collections::VecDeque<RemoveFault>>,
    pub create_started: tokio::sync::Notify,
    pub remove_attempted: tokio::sync::Notify,
    pub remove_calls: Mutex<Vec<String>>,
    pub cold_creates: Mutex<Vec<String>>,
    pub warm_creates: Mutex<Vec<String>>,
    pub promotions: Mutex<Vec<String>>,
    pub restarts: Mutex<Vec<String>>,
    pub fail_prewarm: std::sync::atomic::AtomicBool,
    pub fail_promotion: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
pub(crate) enum RemoveFault {
    Failed,
    TimedOutAfterRemoval,
}

#[cfg(test)]
impl FakeBackend {
    pub fn with_faults(faults: FakeFaults) -> Self {
        Self {
            faults,
            ..Self::default()
        }
    }

    pub async fn seed(&self, name: String) {
        self.boxes.lock().await.insert(
            name,
            FakeBox {
                _spec: None,
                exited: CancellationToken::new(),
                runner: None,
                workspace: Vec::new(),
                stopped: false,
            },
        );
    }

    pub async fn exit(&self, name: &str) {
        if let Some(fake) = self.boxes.lock().await.get(name) {
            fake.exited.cancel();
        }
    }

    async fn insert_box(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        let exited = CancellationToken::new();
        let mut boxes = self.boxes.lock().await;
        match boxes.entry(spec.name.clone()) {
            std::collections::hash_map::Entry::Occupied(_) => return Err(BackendError::Create),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(FakeBox {
                _spec: Some(BoxSpec {
                    name: spec.name.clone(),
                    shape: spec.shape.clone(),
                    network_hosts: spec.network_hosts.clone(),
                }),
                exited: exited.clone(),
                runner: None,
                workspace: Vec::new(),
                stopped: false,
            }),
        };
        Ok(RunningBox { exited })
    }
}

#[cfg(test)]
#[async_trait]
impl Backend for FakeBackend {
    fn policy_domain(&self) -> &'static str {
        "fake"
    }

    async fn restart(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        self.faults.restarts.lock().await.push(spec.name.clone());
        let mut boxes = self.boxes.lock().await;
        let entry = boxes
            .get_mut(&spec.name)
            .filter(|entry| entry.stopped)
            .ok_or(BackendError::Create)?;
        entry.stopped = false;
        entry.exited = CancellationToken::new();
        Ok(RunningBox {
            exited: entry.exited.clone(),
        })
    }

    async fn stop(&self, name: &str) -> Result<(), BackendError> {
        let mut boxes = self.boxes.lock().await;
        let entry = boxes.get_mut(name).ok_or(BackendError::Remove)?;
        if let Some(runner) = entry.runner.take() {
            runner.abort();
        }
        entry.exited.cancel();
        entry.stopped = true;
        Ok(())
    }

    fn resources(&self, cpu_millis: u32, memory_mib: u32) -> Option<(u32, u32)> {
        Some((cpu_millis, memory_mib))
    }

    async fn create(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        self.faults
            .cold_creates
            .lock()
            .await
            .push(spec.name.clone());
        #[cfg(test)]
        {
            self.faults.create_started.notify_one();
            if let Some(gate) = &self.faults.create_gate {
                gate.acquire()
                    .await
                    .map_err(|_| BackendError::Create)?
                    .forget();
            }
        }
        let running = self.insert_box(spec).await?;
        #[cfg(test)]
        if self.faults.fail_create {
            return Err(BackendError::Create);
        }
        Ok(running)
    }

    async fn prewarm(&self, spec: &BoxSpec) -> Result<RunningBox, BackendError> {
        self.faults
            .warm_creates
            .lock()
            .await
            .push(spec.name.clone());
        let running = self.insert_box(spec).await?;
        if self
            .faults
            .fail_prewarm
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(BackendError::Create);
        }
        Ok(running)
    }

    async fn promote(&self, spec: &BoxSpec) -> Result<(), BackendError> {
        self.faults.promotions.lock().await.push(spec.name.clone());
        if self
            .faults
            .fail_promotion
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            Err(BackendError::Policy)
        } else {
            Ok(())
        }
    }

    async fn attach(&self, name: &str) -> Result<RunnerIo, BackendError> {
        let mut boxes = self.boxes.lock().await;
        let fake = boxes.get_mut(name).ok_or(BackendError::Attach)?;
        if fake.runner.is_some() || fake.exited.is_cancelled() {
            return Err(BackendError::Attach);
        }
        let (relay, guest) = duplex(8192);
        let (read, write) = split(guest);
        let exit = fake.exited.clone().drop_guard();
        fake.runner = Some(tokio::spawn(async move {
            let _exit = exit;
            let _ = patina_runner::serve(read, write).await;
        }));
        let (stdout, stdin) = split(relay);
        Ok(RunnerIo {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
        })
    }

    async fn import_workspace(&self, name: &str, archive: &[u8]) -> Result<(), BackendError> {
        let mut boxes = self.boxes.lock().await;
        let fake = boxes.get_mut(name).ok_or(BackendError::Workspace)?;
        fake.workspace = archive.to_vec();
        Ok(())
    }

    async fn export_workspace(&self, name: &str) -> Result<Vec<u8>, BackendError> {
        let boxes = self.boxes.lock().await;
        let fake = boxes.get(name).ok_or(BackendError::Workspace)?;
        if fake.workspace.len() > patina_execution::workspace::MAX_WORKSPACE_BYTES {
            return Err(BackendError::WorkspaceLimit);
        }
        Ok(fake.workspace.clone())
    }

    async fn inventory(&self) -> Result<Vec<InventoryBox>, BackendError> {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering;

            self.faults.list_calls.fetch_add(1, Ordering::Relaxed);
            if self.faults.fail_list.load(Ordering::Relaxed) {
                return Err(BackendError::Inventory);
            }
        }
        Ok(self
            .boxes
            .lock()
            .await
            .iter()
            .map(|(name, entry)| InventoryBox {
                name: name.clone(),
                stopped: entry.stopped,
            })
            .collect())
    }

    async fn remove(&self, name: &str) -> Result<(), BackendError> {
        #[cfg(test)]
        {
            self.faults.remove_calls.lock().await.push(name.to_owned());
            self.faults.remove_attempted.notify_one();
            match self.faults.removes.lock().await.pop_front() {
                Some(RemoveFault::Failed) => return Err(BackendError::Remove),
                Some(RemoveFault::TimedOutAfterRemoval) => {
                    self.remove_box(name).await;
                    return Err(BackendError::RemovalTimeout);
                }
                None => {}
            }
        }
        self.remove_box(name).await;
        Ok(())
    }
}

#[cfg(test)]
impl FakeBackend {
    async fn remove_box(&self, name: &str) {
        let fake = self.boxes.lock().await.remove(name);
        if let Some(fake) = fake {
            fake.exited.cancel();
            if let Some(runner) = fake.runner {
                let _ = runner.await;
            }
        }
    }
}
