use cairn_models_types::embedding::{
    BatchLimits, EmbeddingCapabilities, EmbeddingWidths, PurposeHandling,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Family {
    pub native_dims: Option<u32>,
    pub widths: EmbeddingWidths,
    pub purpose: PurposeHandling,
}

fn prefix(document: &str, query: &str) -> PurposeHandling {
    PurposeHandling::Prefix {
        document: document.to_string(),
        query: query.to_string(),
    }
}

fn family_of(
    native_dims: Option<u32>,
    widths: EmbeddingWidths,
    purpose: PurposeHandling,
) -> Family {
    Family {
        native_dims,
        widths,
        purpose,
    }
}

fn normalize(model_id: &str) -> String {
    let segment = model_id.rsplit('/').next().unwrap_or(model_id);
    let name = segment.to_ascii_lowercase().replace(':', "-");
    name.strip_suffix("-latest")
        .map(str::to_string)
        .unwrap_or(name)
}

pub fn family(model_id: &str) -> Option<Family> {
    let name = normalize(model_id);
    let starts = |prefix: &str| name.starts_with(prefix);

    if starts("text-embedding-3-small") {
        return Some(family_of(
            Some(1536),
            EmbeddingWidths::UpTo { min: 1 },
            PurposeHandling::Ignored,
        ));
    }
    if starts("text-embedding-3-large") {
        return Some(family_of(
            Some(3072),
            EmbeddingWidths::UpTo { min: 1 },
            PurposeHandling::Ignored,
        ));
    }
    if starts("text-embedding-ada-002") {
        return Some(family_of(
            Some(1536),
            EmbeddingWidths::NativeOnly,
            PurposeHandling::Ignored,
        ));
    }

    let qwen = |native| {
        family_of(
            Some(native),
            EmbeddingWidths::UpTo { min: 32 },
            prefix(
                "",
                "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery: ",
            ),
        )
    };
    if starts("qwen3-embedding-0.6b") {
        return Some(qwen(1024));
    }
    if starts("qwen3-embedding-4b") {
        return Some(qwen(2560));
    }
    if starts("qwen3-embedding-8b") {
        return Some(qwen(4096));
    }

    if name == "nomic-embed-text" || starts("nomic-embed-text-v1.5") {
        return Some(family_of(
            Some(768),
            EmbeddingWidths::UpTo { min: 64 },
            prefix("search_document: ", "search_query: "),
        ));
    }

    if starts("e5-") || starts("multilingual-e5-") {
        return Some(family_of(
            None,
            EmbeddingWidths::NativeOnly,
            prefix("passage: ", "query: "),
        ));
    }

    if starts("bge-") && name.contains("-en-v1.5") {
        return Some(family_of(
            None,
            EmbeddingWidths::NativeOnly,
            prefix(
                "",
                "Represent this sentence for searching relevant passages: ",
            ),
        ));
    }

    let nemotron = |native| {
        family_of(
            Some(native),
            EmbeddingWidths::NativeOnly,
            prefix("passage: ", "query: "),
        )
    };
    if starts("nemotron-3-embed-8b") {
        return Some(nemotron(4096));
    }
    if starts("nemotron-3-embed-1b") {
        return Some(nemotron(2048));
    }

    if starts("embeddinggemma") {
        return Some(family_of(
            Some(768),
            EmbeddingWidths::Choices(vec![512, 256, 128]),
            prefix("title: none | text: ", "task: search result | query: "),
        ));
    }

    None
}

pub fn capabilities(
    model_id: &str,
    native_dims: Option<u32>,
    matryoshka: bool,
    limits: BatchLimits,
) -> EmbeddingCapabilities {
    let family = family(model_id);
    let family_native = family.as_ref().and_then(|family| family.native_dims);
    let native_dims = native_dims.or(family_native);
    let widths = match &family {
        Some(family) if matryoshka && family_native.is_some() && native_dims == family_native => {
            family.widths.clone()
        }
        _ => EmbeddingWidths::NativeOnly,
    };
    EmbeddingCapabilities {
        native_dims,
        widths,
        purpose: family
            .map(|family| family.purpose)
            .unwrap_or(PurposeHandling::Ignored),
        limits,
    }
}
