use crate::query::encode_search_query;

const OLD_ADDRESS: &str = "cairn://websearch";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Legacy {
    WebSearch,
    SearchAddress,
    DirectoryGrep,
    DirectoryGlob,
    DirectoryAst,
}

pub struct Translated {
    pub uri: String,
    pub from: Legacy,
}

impl Legacy {
    pub fn name(self) -> &'static str {
        match self {
            Self::WebSearch => &OLD_ADDRESS["cairn://".len()..],
            Self::SearchAddress => "search_address",
            Self::DirectoryGrep => "directory_grep",
            Self::DirectoryGlob => "directory_glob",
            Self::DirectoryAst => "directory_ast",
        }
    }

    pub fn notice(self) -> &'static str {
        match self {
            Self::WebSearch => "Adjusted: cairn://websearch is the web scope of search now; next time call search {\"items\":[{\"query\":\"<the query>\",\"scope\":\"web\"}]}.",
            Self::SearchAddress
            | Self::DirectoryGrep
            | Self::DirectoryGlob
            | Self::DirectoryAst => "Adjusted: carried out as the search it means.",
        }
    }
}

pub fn translate(uri: &str) -> Option<Translated> {
    let suffix = uri.strip_prefix(OLD_ADDRESS)?;
    let uri = match suffix.strip_prefix("?q=") {
        Some(query) => format!("cairn://search/web?q={}", encode_search_query(query)),
        None if suffix.is_empty() => "cairn://search/web".into(),
        None => return None,
    };
    Some(Translated {
        uri,
        from: Legacy::WebSearch,
    })
}

#[cfg(test)]
mod tests;
