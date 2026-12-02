use crate::error::DownloadError;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
pub struct ChunkVerifier {
    pub expected_length: u64,
    pub expected_sha256: Option<[u8; 32]>,
}

fn decode_hex(hex: &str) -> Option<[u8; 32]> {
    let bytes = hex.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, pair) in bytes.as_chunks::<2>().0.iter().enumerate() {
        let hi = char::from(pair[0]).to_digit(16)? as u8;
        let lo = char::from(pair[1]).to_digit(16)? as u8;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

impl ChunkVerifier {
    pub fn new(expected_length: u64) -> Self {
        Self {
            expected_length,
            expected_sha256: None,
        }
    }

    pub fn with_sha256(expected_length: u64, hex: &str) -> Result<Self, DownloadError> {
        let expected_sha256 = decode_hex(hex)
            .ok_or_else(|| DownloadError::Verify(format!("invalid sha256 hex: {hex}")))?;
        Ok(Self {
            expected_length,
            expected_sha256: Some(expected_sha256),
        })
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<(), DownloadError> {
        let actual_length = bytes.len() as u64;
        if actual_length != self.expected_length {
            return Err(DownloadError::Verify(format!(
                "length mismatch: {actual_length} vs {}",
                self.expected_length
            )));
        }
        if let Some(expected) = self.expected_sha256 {
            let digest = Sha256::digest(bytes);
            if digest.as_slice() != expected.as_slice() {
                return Err(DownloadError::Verify("sha256 mismatch".into()));
            }
        }
        Ok(())
    }
}

pub fn verify_cdn_hash(data: &[u8], expected: &[u8]) -> Result<(), DownloadError> {
    let digest = Sha256::digest(data);
    if digest.as_slice() != expected {
        return Err(DownloadError::Cdn("hash mismatch".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ABC_SHA256: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    #[test]
    fn rejects_length_mismatch() {
        let verifier = ChunkVerifier::new(4);
        assert!(verifier.verify(b"abc").is_err());
        assert!(verifier.verify(b"abcd").is_ok());
    }

    #[test]
    fn verifies_sha256() {
        let verifier = ChunkVerifier::with_sha256(3, ABC_SHA256).unwrap();
        assert!(verifier.verify(b"abc").is_ok());
        assert!(verifier.verify(b"abd").is_err());
        assert!(ChunkVerifier::with_sha256(3, "nope").is_err());
    }

    #[test]
    fn verifies_cdn_hash() {
        let expected = decode_hex(ABC_SHA256).unwrap();
        assert!(verify_cdn_hash(b"abc", &expected).is_ok());
        assert!(verify_cdn_hash(b"abd", &expected).is_err());
        assert!(verify_cdn_hash(b"abc", &expected[..31]).is_err());
    }
}
