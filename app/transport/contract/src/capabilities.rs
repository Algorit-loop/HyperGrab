use serde::{Deserialize, Serialize};

/// Capability flags confirmed by an adapter for one resource (spec §3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    pub known_size: bool,
    pub random_access: bool,
    pub resumable: bool,
    pub parallelizable: bool,
    pub stable_identity: bool,
    pub expected_hashes: bool,
    pub multi_file: bool,
    pub live: bool,
}

impl Capabilities {
    const KNOWN_SIZE: u32 = 1 << 0;
    const RANDOM_ACCESS: u32 = 1 << 1;
    const RESUMABLE: u32 = 1 << 2;
    const PARALLELIZABLE: u32 = 1 << 3;
    const STABLE_IDENTITY: u32 = 1 << 4;
    const EXPECTED_HASHES: u32 = 1 << 5;
    const MULTI_FILE: u32 = 1 << 6;
    const LIVE: u32 = 1 << 7;

    /// Compact bit representation used for persistence.
    pub fn to_bits(self) -> u32 {
        let mut b = 0;
        let flags = [
            (self.known_size, Self::KNOWN_SIZE),
            (self.random_access, Self::RANDOM_ACCESS),
            (self.resumable, Self::RESUMABLE),
            (self.parallelizable, Self::PARALLELIZABLE),
            (self.stable_identity, Self::STABLE_IDENTITY),
            (self.expected_hashes, Self::EXPECTED_HASHES),
            (self.multi_file, Self::MULTI_FILE),
            (self.live, Self::LIVE),
        ];
        for (on, bit) in flags {
            if on {
                b |= bit;
            }
        }
        b
    }

    pub fn from_bits(b: u32) -> Self {
        Self {
            known_size: b & Self::KNOWN_SIZE != 0,
            random_access: b & Self::RANDOM_ACCESS != 0,
            resumable: b & Self::RESUMABLE != 0,
            parallelizable: b & Self::PARALLELIZABLE != 0,
            stable_identity: b & Self::STABLE_IDENTITY != 0,
            expected_hashes: b & Self::EXPECTED_HASHES != 0,
            multi_file: b & Self::MULTI_FILE != 0,
            live: b & Self::LIVE != 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bits_roundtrip() {
        for b in 0..256u32 {
            assert_eq!(Capabilities::from_bits(b).to_bits(), b);
        }
    }
}
