use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::graph::ImpactGraph;
use crate::identifiers::{useful, ChangedSymbol, MAX_POSTINGS, MAX_SEED_SYMBOLS};
use crate::lexical::{QueryText, WordQuery};
use crate::query::{is_code, ImpactRequest, ImpactedFile, Reason, ReasonKind};
use crate::MAX_CONTEXT_FILES;

const GRAPH_SEEDS: usize = 5;
const GRAPH_BREADTH: usize = 4;
const MAX_GRAPH_HITS: usize = 200;
const MAX_REASONS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Weights {
    // WHY: word matches score at most 1, so no unnamed file outranks a named one on words alone.
    pub named: f64,
    pub anchor: f64,
    pub graph: f64,
    pub sibling_reads: f64,
}

impl Default for Weights {
    fn default() -> Self {
        Self {
            named: 1.0,
            anchor: 1.0,
            graph: 0.25,
            sibling_reads: 1.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SiblingRead {
    pub path: String,
    pub weight: f64,
    pub reader: Option<String>,
}

pub struct RelevantRequest<'a> {
    pub weights: Weights,
    pub sibling_reads: &'a [SiblingRead],
    pub texts: &'a [QueryText],
    pub anchors: &'a [String],
    pub symbols: &'a [String],
    pub changed_symbols: &'a [ChangedSymbol],
    pub seen: &'a BTreeSet<String>,
    pub limit: usize,
    pub visible: &'a dyn Fn(&str) -> bool,
}

#[derive(Debug, Default)]
pub struct Relevant {
    pub files: Vec<ImpactedFile>,
    pub documents: Vec<ImpactedFile>,
    pub context: Vec<String>,
    pub symbols: Vec<String>,
    pub referenced: Vec<String>,
}

fn words_reason(words: Vec<String>) -> Option<Reason> {
    (!words.is_empty()).then(|| Reason {
        kind: ReasonKind::Words,
        from: None,
        via: Some(words.join(", ")),
    })
}

impl ImpactGraph {
    pub fn relevant(&self, request: &RelevantRequest<'_>) -> Result<Relevant, String> {
        // WHY: one check resolves a path on disk, about 60 us, so each path is asked once and
        // only while a ranked list is being filled.
        let checked = RefCell::new(HashMap::<String, bool>::new());
        let visible = |path: &str| {
            if let Some(known) = checked.borrow().get(path) {
                return *known;
            }
            let allowed = (request.visible)(path);
            checked.borrow_mut().insert(path.to_owned(), allowed);
            allowed
        };
        let request = &RelevantRequest {
            visible: &visible,
            ..*request
        };
        let query = WordQuery::new(request.texts);
        let code = &self.corpus.code;
        let lexical = code.scores(&query);
        let mut scores = lexical.clone();
        let text = request
            .texts
            .iter()
            .map(|part| part.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let named = self.corpus.named(&text);
        let weights = request.weights;
        let anchors: BTreeSet<&String> = request.anchors.iter().collect();
        for (path, weight) in named.paths.iter().map(|path| (path, weights.named)).chain(
            anchors
                .into_iter()
                .filter(|path| !named.paths.contains(*path))
                .map(|path| (path, weights.anchor)),
        ) {
            if let Some(id) = self.corpus.id(path) {
                scores[id] += weight;
            }
        }
        let ordered = |scores: &[f64]| {
            let mut ids: Vec<usize> = (0..scores.len()).filter(|id| scores[*id] > 0.0).collect();
            ids.sort_by(|a, b| {
                scores[*b]
                    .total_cmp(&scores[*a])
                    .then_with(|| self.corpus.path(*a).cmp(self.corpus.path(*b)))
            });
            ids
        };
        let seeds: Vec<usize> = ordered(&scores)
            .into_iter()
            .filter(|id| visible(self.corpus.path(*id)))
            .take(GRAPH_SEEDS)
            .collect();
        let seed_paths: Vec<String> = seeds
            .iter()
            .map(|id| self.corpus.path(*id).to_owned())
            .collect();
        let mut unique = BTreeSet::new();
        let symbols: Vec<String> = request
            .symbols
            .iter()
            .chain(&named.symbols)
            .filter(|name| unique.insert(name.as_str()))
            .take(MAX_SEED_SYMBOLS)
            .cloned()
            .collect();
        let hits = self
            .query(&ImpactRequest {
                seeds: &seed_paths,
                symbols: &symbols,
                changed_symbols: request.changed_symbols,
                branch: None,
                limit: (GRAPH_BREADTH * request.limit + request.seen.len()).min(MAX_GRAPH_HITS),
                visible: &visible,
            })?
            .files;
        let best = hits.iter().map(|hit| hit.score).fold(0.0, f64::max);
        let mut linked: HashMap<usize, Vec<Reason>> = HashMap::new();
        for hit in hits {
            if let Some(id) = self.corpus.id(&hit.path).filter(|_| best > 0.0) {
                scores[id] += weights.graph * hit.score / best * self.corpus.prior(id);
                linked.insert(id, hit.reasons);
            }
        }
        // WHY: the graph never returns its own seeds, so without this its hits could overtake them.
        if best > 0.0 {
            for id in &seeds {
                scores[*id] += weights.graph * self.corpus.prior(*id);
            }
        }
        let most_read = request
            .sibling_reads
            .iter()
            .map(|read| read.weight)
            .fold(0.0, f64::max);
        let mut readers = HashMap::new();
        for read in request.sibling_reads {
            if let Some(id) = self.corpus.id(&read.path).filter(|_| most_read > 0.0) {
                scores[id] += weights.sibling_reads * read.weight / most_read;
                readers.insert(id, read.reader.clone());
            }
        }
        let (mut context, mut listed) = (Vec::new(), Vec::new());
        for id in ordered(&scores) {
            let path = self.corpus.path(id);
            let wanted = listed.len() < request.limit && !request.seen.contains(path);
            let steers = context.len() < MAX_CONTEXT_FILES;
            if listed.len() == request.limit && !steers {
                break;
            }
            if !(wanted || steers) || !visible(path) {
                continue;
            }
            if steers {
                context.push(path.to_owned());
            }
            if wanted {
                listed.push(id);
            }
        }
        let files = listed
            .into_iter()
            .map(|id| {
                let path = self.corpus.path(id);
                let mut reasons = Vec::new();
                if named.paths.contains(path) {
                    reasons.push(Reason {
                        kind: ReasonKind::Named,
                        from: None,
                        via: None,
                    });
                }
                if let Some(reader) = readers.remove(&id) {
                    reasons.push(Reason {
                        kind: ReasonKind::SiblingRead,
                        from: None,
                        via: reader,
                    });
                }
                if lexical[id] > 0.0 {
                    reasons.extend(words_reason(code.explain(&query, id)));
                }
                reasons.extend(linked.remove(&id).unwrap_or_default());
                reasons.truncate(MAX_REASONS);
                ImpactedFile {
                    path: path.to_owned(),
                    score: scores[id],
                    reasons,
                }
            })
            .collect();
        let documents = self.relevant_documents(&query, &context, &symbols, request);
        let referenced = self.referenced(&symbols, request);
        Ok(Relevant {
            files,
            documents,
            context,
            symbols,
            referenced,
        })
    }

    // WHY: graph hits leave out their own seeds, so they miss a symbol found only in the top files.
    fn referenced(&self, symbols: &[String], request: &RelevantRequest<'_>) -> Vec<String> {
        let changed = request
            .changed_symbols
            .iter()
            .filter(|symbol| (request.visible)(&symbol.path))
            .map(|symbol| &symbol.name);
        let mut unique = BTreeSet::new();
        symbols
            .iter()
            .chain(changed)
            .filter(|name| useful(name) && unique.insert(name.as_str()))
            .filter(|name| {
                self.identifiers.postings(name).is_some_and(|paths| {
                    paths.len() <= MAX_POSTINGS
                        && paths.iter().any(|(path, _)| {
                            let path: &str = path.as_ref();
                            is_code(path) && (request.visible)(path)
                        })
                })
            })
            .cloned()
            .collect()
    }

    fn relevant_documents(
        &self,
        query: &WordQuery,
        context: &[String],
        symbols: &[String],
        request: &RelevantRequest<'_>,
    ) -> Vec<ImpactedFile> {
        let mut found: BTreeMap<String, ImpactedFile> = self
            .corpus
            .documents
            .rank(query, usize::MAX, &|_| true)
            .into_iter()
            .map(|hit| {
                let file = ImpactedFile {
                    path: hit.key.clone(),
                    score: hit.score,
                    reasons: words_reason(hit.words).into_iter().collect(),
                };
                (hit.key, file)
            })
            .collect();
        let linked = self.linked_documents(&self.context_terms(context, symbols), request.visible);
        let best = linked.iter().map(|(_, hit)| hit.weight).fold(0.0, f64::max);
        for (path, hit) in linked {
            let file = found.entry(path.clone()).or_insert_with(|| ImpactedFile {
                path,
                score: 0.0,
                reasons: Vec::new(),
            });
            file.score += request.weights.graph * hit.weight / best;
            file.reasons.push(Reason {
                kind: ReasonKind::Doc,
                from: Some(hit.from),
                via: Some(hit.via),
            });
        }
        let mut documents: Vec<_> = found
            .into_values()
            .filter(|file| !request.seen.contains(&file.path))
            .collect();
        documents.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.path.cmp(&b.path))
        });
        documents
            .into_iter()
            .filter(|file| (request.visible)(&file.path))
            .take(request.limit)
            .collect()
    }

    #[doc(hidden)]
    pub fn indexed_words(&self) -> impl Iterator<Item = (&str, &str)> {
        self.stored
            .files
            .iter()
            .filter(|(_, facts)| !facts.words.is_empty())
            .map(|(path, facts)| (path.as_str(), facts.words.as_str()))
    }
}
