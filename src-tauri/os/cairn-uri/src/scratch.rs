pub(crate) fn parse_segments(parts: &[&str]) -> Result<Vec<String>, String> {
    crate::bucket::decode_segments("scratch", parts.iter().copied(), &parts.join("/"))
}

pub fn validate_segments(segments: &[String]) -> Result<(), String> {
    crate::bucket::validate_segments_for("scratch", segments)
}
