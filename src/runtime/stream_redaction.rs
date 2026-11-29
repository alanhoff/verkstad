//! Bounded byte-stream redaction across arbitrary transport frames.
//!
//! The caller must supply every secret before emitting data. The stream must be
//! restarted before a newly introduced credential can be safely disclosed.
use anyhow::{Result, ensure};
use std::collections::VecDeque;

const MAX_SECRET_BYTES: usize = 65_536;
const REPLACEMENT: &[u8] = b"[redacted]";

/// Holds a trailing window until it cannot be the start of a secret.
pub struct StreamRedactor {
    secrets: Vec<Vec<u8>>,
    pending: VecDeque<u8>,
    longest: usize,
}

impl StreamRedactor {
    pub fn new(mut secrets: Vec<Vec<u8>>) -> Result<Self> {
        secrets.retain(|secret| !secret.is_empty());
        secrets.sort_unstable_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.dedup();
        let longest = secrets.first().map_or(1, Vec::len);
        ensure!(
            longest <= MAX_SECRET_BYTES,
            "stream redaction secret exceeds size limit"
        );
        Ok(Self {
            secrets,
            pending: VecDeque::new(),
            longest,
        })
    }

    /// Consume a transport frame. An incomplete suffix stays private until a later frame.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for &byte in bytes {
            self.pending.push_back(byte);
            self.drain_ready(false, &mut out);
        }
        out
    }

    /// Finish after the source ends; do not call this when abandoning a failed source.
    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.drain_ready(true, &mut out);
        out
    }

    fn drain_ready(&mut self, final_chunk: bool, out: &mut Vec<u8>) {
        while !self.pending.is_empty() && (final_chunk || self.pending.len() >= self.longest) {
            if let Some(secret) = self.secrets.iter().find(|secret| {
                secret.len() <= self.pending.len()
                    && self.pending.iter().zip(secret.iter()).all(|(a, b)| a == b)
            }) {
                self.pending.drain(..secret.len());
                out.extend_from_slice(REPLACEMENT);
            } else if let Some(byte) = self.pending.pop_front() {
                out.push(byte);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secrets_at_every_frame_boundary() -> Result<()> {
        let input = b"before token-secret after token-secret!";
        for split in 0..=input.len() {
            let mut scrub = StreamRedactor::new(vec![b"token-secret".to_vec()])?;
            let mut output = scrub.push(&input[..split]);
            output.extend(scrub.push(&input[split..]));
            output.extend(scrub.finish());
            assert_eq!(output, b"before [redacted] after [redacted]!");
        }
        Ok(())
    }

    #[test]
    fn longest_match_and_disconnected_tail_remain_private() -> Result<()> {
        let mut scrub = StreamRedactor::new(vec![b"abc".to_vec(), b"abcdef".to_vec()])?;
        assert!(scrub.push(b"abc").is_empty());
        let mut output = scrub.push(b"def!");
        output.extend(scrub.finish());
        assert_eq!(output, b"[redacted]!");
        let mut disconnected = StreamRedactor::new(vec![b"password".to_vec()])?;
        assert!(disconnected.push(b"pass").is_empty());
        Ok(())
    }

    #[test]
    fn rejects_unbounded_secrets() {
        assert!(StreamRedactor::new(vec![vec![b'x'; MAX_SECRET_BYTES + 1]]).is_err());
    }
}
