//! Engine harness for integration tests: temp dirs inside the project (`TMP`),
//! manual network monitor, HTTP + fake adapters.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use hg_application::{DpapiMemorySecrets, Engine, EngineConfig, JobView, Snapshot};
use hg_core::JobState;
use hg_platform_windows::{ManualNetworkMonitor, NetworkStatus};
use hg_transport_contract::fake::FakeTransport;
use hg_transport_contract::AdapterRegistry;
use hg_transport_http::{HttpConfig, HttpTransport};

pub struct Harness {
    pub engine: Engine,
    pub net: ManualNetworkMonitor,
    pub fake: FakeTransport,
    pub cfg: EngineConfig,
    pub http_cfg: HttpConfig,
    pub secrets: Arc<DpapiMemorySecrets>,
    _root: tempfile::TempDir,
}

impl Harness {
    pub async fn new() -> Self {
        Self::with(|_| {}, |_| {}).await
    }

    pub async fn with(cfg_fn: impl FnOnce(&mut EngineConfig), http_fn: impl FnOnce(&mut HttpConfig)) -> Self {
        let root = tempfile::Builder::new().prefix("hg-it-").tempdir().expect("tempdir");
        let data = root.path().join("data");
        let dl = root.path().join("downloads");
        std::fs::create_dir_all(&dl).unwrap();
        let mut cfg = EngineConfig::new(data, dl);
        cfg.checkpoint_interval = Duration::from_millis(200);
        cfg.retry.base = Duration::from_millis(100);
        cfg.retry.max_backoff = Duration::from_millis(400);
        cfg.progress_interval = Duration::from_millis(50);
        cfg.exit_grace = Duration::from_secs(10);
        cfg_fn(&mut cfg);
        let mut http_cfg = HttpConfig::default();
        http_cfg.connect_timeout = Duration::from_secs(3);
        http_cfg.response_timeout = Duration::from_secs(5);
        http_fn(&mut http_cfg);
        let net = ManualNetworkMonitor::new();
        let fake = FakeTransport::new();
        let secrets = Arc::new(DpapiMemorySecrets::default());
        let engine = start(&cfg, &http_cfg, &net, &fake, &secrets).await;
        Self { engine, net, fake, cfg, http_cfg, secrets, _root: root }
    }

    pub fn download_dir(&self) -> &Path {
        &self.cfg.default_download_dir
    }

    pub fn data_dir(&self) -> &Path {
        &self.cfg.data_dir
    }

    /// Graceful exit + reopen (simulates closing with X and starting the app again).
    pub async fn restart(&mut self) {
        let r = self.engine.shutdown().await.expect("shutdown");
        assert!(r.clean, "shutdown should be clean: {r:?}");
        self.engine = start(&self.cfg, &self.http_cfg, &self.net, &self.fake, &self.secrets).await;
    }

    /// Reopen after caller already invoked `self.engine.shutdown()`.
    pub async fn reopen_after_manual_shutdown(&mut self) {
        self.engine = start(&self.cfg, &self.http_cfg, &self.net, &self.fake, &self.secrets).await;
    }

    /// Kill without any persistence + reopen.
    pub async fn crash_restart(&mut self) {
        self.engine.crash_for_test().await;
        self.engine = start(&self.cfg, &self.http_cfg, &self.net, &self.fake, &self.secrets).await;
    }

    pub fn set_online(&self, on: bool) {
        self.net.set(if on { NetworkStatus::Online } else { NetworkStatus::Offline });
    }

    pub async fn snapshot(&self) -> Snapshot {
        self.engine.snapshot().await.expect("snapshot")
    }

    pub async fn job(&self, id: &str) -> JobView {
        self.snapshot().await.jobs.into_iter().find(|j| j.id == id).expect("job in snapshot")
    }

    pub async fn wait_for<F: Fn(&JobView) -> bool>(&self, id: &str, timeout: Duration, f: F) -> JobView {
        let t0 = Instant::now();
        loop {
            let j = self.job(id).await;
            if f(&j) {
                return j;
            }
            if t0.elapsed() > timeout {
                panic!("timeout waiting for condition; job = {j:#?}");
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    pub async fn wait_state(&self, id: &str, state: JobState, timeout: Duration) -> JobView {
        self.wait_for(id, timeout, |j| j.state == state).await
    }

    pub fn files_in_download_dir(&self) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(self.download_dir())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }
}

async fn start(
    cfg: &EngineConfig,
    http_cfg: &HttpConfig,
    net: &ManualNetworkMonitor,
    fake: &FakeTransport,
    secrets: &Arc<DpapiMemorySecrets>,
) -> Engine {
    let mut reg = AdapterRegistry::new();
    reg.register(Arc::new(HttpTransport::new(http_cfg.clone()).expect("http transport")));
    reg.register(Arc::new(fake.clone()));
    Engine::start(cfg.clone(), reg, Arc::new(net.clone()), secrets.clone()).await.expect("engine start")
}

pub fn read(p: impl AsRef<Path>) -> Vec<u8> {
    std::fs::read(p).expect("read file")
}

pub fn path_of(v: &JobView) -> PathBuf {
    v.final_path.clone().expect("final path")
}
