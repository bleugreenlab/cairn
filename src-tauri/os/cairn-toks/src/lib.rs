use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

#[cfg(toks_native)]
mod native;
#[cfg(toks_native)]
mod sys;
#[cfg(toks_native)]
use native as imp;

#[cfg(not(toks_native))]
mod stub;
#[cfg(not(toks_native))]
use stub as imp;

pub const NATIVE: bool = cfg!(toks_native);

pub const MAX_TEXT: usize = 1 << 29;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cut {
    pub byte_offset: usize,
    pub tokens: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AddedTokens {
    #[default]
    Matched,
    Ignored,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutStrategy {
    Certified,
    TokenBytes,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LoadError {
    UnsupportedTarget,
    Refused {
        code: i64,
        what: String,
    },
    Library {
        version: String,
        abi_major: u32,
        abi_minor: u32,
    },
    Path(String),
    Embedded(String),
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoadError::UnsupportedTarget => write!(f, "toks has no build for this target"),
            LoadError::Refused { code, what } => write!(f, "toks refused the tokenizer ({code}): {what}"),
            LoadError::Library {
                version,
                abi_major,
                abi_minor,
            } => write!(
                f,
                "linked toks {version} (ABI {abi_major}.{abi_minor}) is not the pinned 0.3.2 (ABI 0.4)"
            ),
            LoadError::Path(path) => write!(f, "tokenizer path cannot be passed to toks: {path}"),
            LoadError::Embedded(what) => write!(f, "the embedded tokenizer is not its pinned file: {what}"),
        }
    }
}

impl std::error::Error for LoadError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EncodeError {
    TooLong { len: usize },
    Toks { code: i64 },
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncodeError::TooLong { len } => {
                write!(f, "text of {len} bytes exceeds toks' {MAX_TEXT}-byte limit")
            }
            EncodeError::Toks { code } => write!(f, "toks encode failed with code {code}"),
        }
    }
}

impl std::error::Error for EncodeError {}

pub struct Tokenizer {
    inner: imp::Tokenizer,
}

impl Tokenizer {
    pub fn from_json(bytes: &[u8]) -> Result<Self, LoadError> {
        Self::from_json_with(bytes, AddedTokens::Matched)
    }

    pub fn from_json_with(bytes: &[u8], added: AddedTokens) -> Result<Self, LoadError> {
        imp::Tokenizer::from_json(bytes, added).map(|inner| Self { inner })
    }

    pub fn from_dir(dir: &Path) -> Result<Self, LoadError> {
        imp::Tokenizer::from_dir(dir).map(|inner| Self { inner })
    }

    pub fn source_sha256(&self) -> [u8; 32] {
        self.inner.source_sha256()
    }

    pub fn name(&self) -> &str {
        self.inner.name()
    }

    pub fn has_certified_cuts(&self) -> bool {
        self.inner.has_certified_cuts()
    }

    pub fn count(&self, text: &str) -> Result<u32, EncodeError> {
        self.inner.count(text)
    }

    pub fn cut(&self, text: &str, budget: u32) -> Result<Cut, EncodeError> {
        self.inner.cut(text, budget, None)
    }

    pub fn cut_with(
        &self,
        text: &str,
        budget: u32,
        strategy: CutStrategy,
    ) -> Result<Cut, EncodeError> {
        self.inner.cut(text, budget, Some(strategy))
    }

    pub fn encode(&self, text: &str) -> Result<Vec<u32>, EncodeError> {
        self.inner.encode(text)
    }

    #[doc(hidden)]
    pub fn encode_whole(&self, text: &str) -> Result<Vec<u32>, EncodeError> {
        self.inner.encode_whole(text)
    }

    pub fn token_bytes(&self, id: u32) -> Option<&[u8]> {
        self.inner.token_bytes(id)
    }
}

pub const O200K_REPO: &str = "openai/gpt-oss-20b";
pub const O200K_REVISION: &str = "6cee5e81ee83917806bbde320786a8fb61efebee";
pub const O200K_SHA256: &str = "0614fe83cadab421296e664e1f48f4261fa8fef6e03e63bb75c20f38e37d07d3";
pub const O200K_SIZE: usize = 27_868_174;

pub fn o200k() -> Result<&'static Tokenizer, LoadError> {
    static O200K: OnceLock<Result<Tokenizer, LoadError>> = OnceLock::new();
    // WHY: a failed load of the embedded file is a defect, not a property of any input, so the error is cached for the process too.
    O200K
        .get_or_init(|| {
            let json = imp::o200k_json()?;
            let tokenizer = Tokenizer::from_json_with(&json, AddedTokens::Ignored)?;
            let parsed = hex(&tokenizer.source_sha256());
            if parsed != O200K_SHA256 {
                return Err(LoadError::Embedded(format!(
                    "toks parsed sha256 {parsed}, the pin is {O200K_SHA256}"
                )));
            }
            Ok(tokenizer)
        })
        .as_ref()
        .map_err(Clone::clone)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
