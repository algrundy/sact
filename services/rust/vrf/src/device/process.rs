use super::{WorkerRequest, WorkerResult, lock::DeviceLock, traits::Receiver};
use async_trait::async_trait;
use sact_runtime::ServiceError;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, process::Command, sync::oneshot};
pub struct ProcessReceiver {
    pub executable: PathBuf,
    pub state_dir: PathBuf,
}
struct CancelOnDrop(Option<oneshot::Sender<()>>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}
struct WorkDir(PathBuf);
impl Drop for WorkDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[async_trait]
impl Receiver for ProcessReceiver {
    async fn capture(
        &self,
        job: WorkerRequest,
        timeout: Duration,
    ) -> Result<WorkerResult, ServiceError> {
        let executable = self.executable.clone();
        let state = self.state_dir.clone();
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        let _cancel = CancelOnDrop(Some(cancel_tx));
        let task = tokio::spawn(async move {
            let _lock = DeviceLock::acquire(
                &state.join("locks"),
                &format!("{}:{}", job.binding.backend.driver(), job.binding.serial),
            )?;
            let path = state.join("work").join(uuid::Uuid::now_v7().to_string());
            tokio::fs::create_dir_all(&path)
                .await
                .map_err(|_| ServiceError::backend_unavailable())?;
            let work = WorkDir(path);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&work.0, std::fs::Permissions::from_mode(0o700))
                    .map_err(|_| ServiceError::backend_unavailable())?;
            }
            let bytes = serde_json::to_vec(&job).map_err(|_| ServiceError::internal())?;
            let error_file = std::fs::File::create(work.0.join("worker.stderr"))
                .map_err(|_| ServiceError::backend_unavailable())?;
            let mut command = Command::new(&executable);
            command
                .arg("capture-worker")
                .arg("--output")
                .arg(&work.0)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::from(error_file))
                .kill_on_drop(true);
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt;
                let fd = _lock.descriptor();
                let parent = std::process::id() as libc::pid_t;
                // SAFETY: only async-signal-safe syscalls run between fork and exec.
                // The inherited descriptor keeps the device lock alive if the parent dies.
                unsafe {
                    command.as_std_mut().pre_exec(move || {
                        if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        #[cfg(target_os = "linux")]
                        {
                            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) < 0 {
                                return Err(std::io::Error::last_os_error());
                            }
                            if libc::getppid() != parent {
                                libc::_exit(1);
                            }
                        }
                        Ok(())
                    });
                }
            }
            let mut child = command
                .spawn()
                .map_err(|_| ServiceError::backend_unavailable())?;
            let mut stdin = child.stdin.take().ok_or_else(ServiceError::internal)?;
            if stdin.write_all(&bytes).await.is_err() {
                let _ = child.kill().await;
                return Err(ServiceError::backend_unavailable());
            }
            drop(stdin);
            let status = tokio::select! {
             status=child.wait()=>status.map_err(|_|ServiceError::backend_unavailable())?,
             _=tokio::time::sleep(timeout)=>{let _=child.kill().await;return Err(ServiceError::operation_timeout());},
             _=&mut cancel_rx=>{let _=child.kill().await;return Err(ServiceError::new(409,"capture_cancelled",false,"capture was cancelled"));}
            };
            if !status.success() {
                use std::io::Read;
                let mut detail = String::new();
                if let Ok(file) = std::fs::File::open(work.0.join("worker.stderr")) {
                    let _ = file.take(8192).read_to_string(&mut detail);
                }
                return Err(ServiceError::new(
                    422,
                    "acquisition_failed",
                    false,
                    "receiver acquisition failed; reserved measurement will not be repeated",
                )
                .with_private_detail(detail));
            }
            let manifest_path = work.0.join("result.json");
            if tokio::fs::metadata(&manifest_path)
                .await
                .map_err(|_| ServiceError::internal())?
                .len()
                > 262144
            {
                return Err(ServiceError::internal());
            }
            let mut result: WorkerResult = serde_json::from_slice(
                &tokio::fs::read(manifest_path)
                    .await
                    .map_err(|_| ServiceError::internal())?,
            )
            .map_err(|_| ServiceError::internal())?;
            if result.segments.len() != job.request.centers_hz.len() {
                return Err(ServiceError::internal());
            }
            for (i, segment) in result.segments.iter_mut().enumerate() {
                let file = work.0.join(format!("iq-{i}.bin"));
                let size = tokio::fs::metadata(&file)
                    .await
                    .map_err(|_| ServiceError::internal())?
                    .len();
                if size != job.request.samples_per_center * 8 || size > job.binding.maximum_iq_bytes
                {
                    return Err(ServiceError::internal());
                }
                segment.bytes = tokio::fs::read(file)
                    .await
                    .map_err(|_| ServiceError::internal())?;
            }
            Ok(result)
        });
        task.await.map_err(|_| ServiceError::internal())?
    }
    async fn check(&self, binding: &crate::config::RfBinding) -> Result<(), ServiceError> {
        if binding.backend == super::Backend::Fixture {
            return Ok(());
        }
        let mut child = Command::new(&self.executable)
            .arg("probe")
            .arg("--backend")
            .arg(binding.backend.driver())
            .arg("--serial")
            .arg(&binding.serial)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| ServiceError::backend_unavailable())?;
        let result = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        match result {
            Ok(Ok(s)) if s.success() => Ok(()),
            _ => {
                let _ = child.kill().await;
                Err(ServiceError::backend_unavailable())
            }
        }
    }
}
/// Fixture adapter for application tests; the production fixture path still
/// runs in the supervised child and exercises the same lifetime boundary.
pub struct FixtureReceiver;
#[async_trait]
impl Receiver for FixtureReceiver {
    async fn capture(&self, job: WorkerRequest, _: Duration) -> Result<WorkerResult, ServiceError> {
        super::run_worker(&job).map_err(|_| ServiceError::internal())
    }
    async fn check(&self, _: &crate::config::RfBinding) -> Result<(), ServiceError> {
        Ok(())
    }
}
pub fn process_receiver(state_dir: PathBuf) -> anyhow::Result<Arc<dyn Receiver>> {
    Ok(Arc::new(ProcessReceiver {
        executable: std::env::current_exe()?,
        state_dir,
    }))
}
