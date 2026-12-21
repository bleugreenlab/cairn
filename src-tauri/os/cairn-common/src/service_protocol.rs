use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SERVICE_TIMEOUT_ENV: &str = "CAIRN_SERVICE_CALL_TIMEOUT_SECONDS";
pub const DRAIN_FRAME: &[u8] = b"{\"type\":\"drain\"}\n";

pub const MAX_LINE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ServiceError {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServiceFrame {
    Ready {
        #[serde(default)]
        methods: Vec<String>,
    },
    Result {
        id: String,
        ok: bool,
        #[serde(default)]
        value: Option<Value>,
        #[serde(default)]
        error: Option<ServiceError>,
    },
    Drained,
}

impl ServiceFrame {
    pub fn decode(line: &[u8]) -> Result<Self, String> {
        let frame: ServiceFrame = serde_json::from_slice(line)
            .map_err(|error| format!("not a service frame ({error}): {}", preview(line, 200)))?;
        if let ServiceFrame::Result {
            ok: false,
            error: None,
            ..
        } = &frame
        {
            return Err("a failed result must carry an error".into());
        }
        Ok(frame)
    }
}

pub fn preview(bytes: &[u8], max: usize) -> String {
    let cut = bytes.len().min(max);
    let mut text = String::from_utf8_lossy(&bytes[..cut]).into_owned();
    if bytes.len() > max {
        text.push('…');
    }
    text
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Line {
    Complete(Vec<u8>),
    Oversized { prefix: Vec<u8>, total: usize },
}

#[derive(Debug)]
pub struct LineAssembler {
    cap: usize,
    buffer: Vec<u8>,
    overflow: usize,
}

impl LineAssembler {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            buffer: Vec::new(),
            overflow: 0,
        }
    }

    pub fn push(&mut self, mut chunk: &[u8]) -> Vec<Line> {
        let mut lines = Vec::new();
        while !chunk.is_empty() {
            let (piece, ended) = match chunk.iter().position(|b| *b == b'\n') {
                Some(at) => (&chunk[..at], true),
                None => (chunk, false),
            };
            let room = self.cap.saturating_sub(self.buffer.len());
            let kept = piece.len().min(room);
            self.buffer.extend_from_slice(&piece[..kept]);
            self.overflow += piece.len() - kept;
            if ended {
                lines.push(self.take());
                chunk = &chunk[piece.len() + 1..];
            } else {
                chunk = &[];
            }
        }
        lines
    }

    pub fn finish(&mut self) -> Option<Line> {
        (!self.buffer.is_empty() || self.overflow > 0).then(|| self.take())
    }

    fn take(&mut self) -> Line {
        let mut buffer = std::mem::take(&mut self.buffer);
        if buffer.last() == Some(&b'\r') && self.overflow == 0 {
            buffer.pop();
        }
        let overflow = std::mem::take(&mut self.overflow);
        if overflow > 0 {
            Line::Oversized {
                total: buffer.len() + overflow,
                prefix: buffer,
            }
        } else {
            Line::Complete(buffer)
        }
    }
}
