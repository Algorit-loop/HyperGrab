use std::sync::Arc;

use url::Url;

use crate::TransportAdapter;

/// Schemes recognised by the product roadmap but not implemented yet.
const PLANNED_SCHEMES: &[(&str, &str)] = &[
    ("ftp", "FTP (planned P1)"),
    ("ftps", "FTPS (planned P1)"),
    ("sftp", "SFTP (planned P1)"),
    ("scp", "SCP (planned P1)"),
    ("smb", "SMB (planned P1)"),
    ("file", "local/UNC share (planned P1)"),
    ("magnet", "BitTorrent magnet (planned P2)"),
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported protocol `{scheme}`: {detail}")]
pub struct UnsupportedProtocol {
    pub scheme: String,
    pub detail: String,
}

/// Chooses an adapter by URL scheme.
#[derive(Clone, Default)]
pub struct AdapterRegistry {
    adapters: Vec<Arc<dyn TransportAdapter>>,
}

impl AdapterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, adapter: Arc<dyn TransportAdapter>) {
        self.adapters.push(adapter);
    }

    pub fn by_name(&self, name: &str) -> Option<Arc<dyn TransportAdapter>> {
        self.adapters.iter().find(|a| a.name() == name).cloned()
    }

    pub fn select(&self, url: &Url) -> Result<Arc<dyn TransportAdapter>, UnsupportedProtocol> {
        let scheme = url.scheme().to_ascii_lowercase();
        if let Some(a) = self.adapters.iter().find(|a| a.schemes().contains(&scheme.as_str())) {
            return Ok(a.clone());
        }
        let detail = PLANNED_SCHEMES
            .iter()
            .find(|(s, _)| *s == scheme)
            .map(|(_, d)| format!("{d} is not implemented in this build"))
            .unwrap_or_else(|| "no adapter available for this scheme".to_string());
        Err(UnsupportedProtocol { scheme, detail })
    }
}
