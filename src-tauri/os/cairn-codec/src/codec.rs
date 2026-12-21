const ZSTD_LEVEL: i32 = 3;

pub const CODEC_NONE: &str = "none";
pub const CODEC_ZSTD_V1: &str = "zstd_v1";

pub fn compress(data: &[u8]) -> Result<Vec<u8>, String> {
    zstd::encode_all(data, ZSTD_LEVEL).map_err(|e| format!("zstd compression failed: {e}"))
}

pub fn decompress(codec: &str, blob: &[u8]) -> Result<Vec<u8>, String> {
    match codec {
        CODEC_ZSTD_V1 => {
            zstd::decode_all(blob).map_err(|e| format!("zstd decompression failed: {e}"))
        }
        CODEC_NONE => Ok(blob.to_vec()),
        other => Err(format!("unknown codec marker: {other}")),
    }
}

pub fn decompress_bounded(codec: &str, blob: &[u8], limit: usize) -> Result<Vec<u8>, String> {
    use std::io::Read as _;

    if codec == CODEC_NONE && blob.len() <= limit {
        return Ok(blob.to_vec());
    }
    if codec != CODEC_ZSTD_V1 {
        return Err("unsupported or oversized compressed payload".into());
    }
    let mut decoder = zstd::stream::read::Decoder::new(blob).map_err(|error| error.to_string())?;
    decoder
        .window_log_max(23)
        .map_err(|error| error.to_string())?;
    let mut result = Vec::new();
    decoder
        .take(u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1))
        .read_to_end(&mut result)
        .map_err(|error| error.to_string())?;
    if result.len() > limit {
        return Err("compressed payload exceeds output limit".into());
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_text_payload() {
        let original = "the quick brown fox jumps over the lazy dog\n".repeat(64);
        let blob = compress(original.as_bytes()).unwrap();
        assert!(
            blob.len() < original.len(),
            "repetitive text should compress"
        );
        assert_eq!(
            decompress(CODEC_ZSTD_V1, &blob).unwrap(),
            original.as_bytes()
        );
    }

    #[test]
    fn round_trips_binary_payload() {
        let original: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
        let blob = compress(&original).unwrap();
        assert_eq!(decompress(CODEC_ZSTD_V1, &blob).unwrap(), original);
    }

    #[test]
    fn round_trips_empty_payload() {
        let blob = compress(&[]).unwrap();
        assert_eq!(decompress(CODEC_ZSTD_V1, &blob).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn none_marker_passes_bytes_through() {
        assert_eq!(decompress(CODEC_NONE, b"raw bytes").unwrap(), b"raw bytes");
    }

    #[test]
    fn unknown_marker_is_rejected() {
        assert!(decompress("zstd_v2", b"anything").is_err());
    }
}
