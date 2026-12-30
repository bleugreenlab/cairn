use std::collections::BTreeSet;
use std::fmt;
use std::sync::OnceLock;

use crate::percent::decode_component;
use crate::samples::{every_resource_variant, vocabulary_instances};
use crate::{parse_uri, CairnResource};

const SCHEME: &str = "cairn://";

const PROBES: [&str; 2] = ["zz9probe", "7"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UriRefusal {
    Malformed(MalformedUri),
    Unknown(UnknownSegment),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MalformedUri {
    Scheme,
    Empty,
    EmptySegment { position: usize },
    PercentEscape { segment: String },
    InvalidValue { segment: Option<String> },
    Incomplete { next: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSegment {
    pub parent: String,
    pub segment: String,
    pub known: Vec<String>,
    pub nearest: Option<String>,
}

impl UnknownSegment {
    pub fn is_family(&self) -> bool {
        self.parent == SCHEME
    }

    pub fn address_of(&self, name: &str) -> String {
        if self.is_family() {
            format!("{SCHEME}{name}")
        } else {
            format!("{}/{name}", self.parent)
        }
    }

    pub fn address(&self) -> String {
        self.address_of(&self.segment)
    }
}

impl fmt::Display for MalformedUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scheme => write!(f, "it does not start with `{SCHEME}`"),
            Self::Empty => write!(f, "nothing follows `{SCHEME}`"),
            Self::EmptySegment { position } => {
                write!(f, "segment {position} is empty (a doubled or trailing `/`)")
            }
            Self::PercentEscape { segment } => write!(
                f,
                "`{segment}` has a `%` that is not two hex digits escaping valid UTF-8"
            ),
            Self::InvalidValue {
                segment: Some(segment),
            } => write!(
                f,
                "it has the shape of a known resource, but `{segment}` is not a value that \
                 place accepts (for example, an id that must be a positive number)"
            ),
            Self::InvalidValue { segment: None } => write!(
                f,
                "it has the shape of a known resource, but one of its values does not fit its \
                 place (for example, an id that must be a positive number)"
            ),
            Self::Incomplete { next } if next.is_empty() => {
                write!(f, "it stops before it names a resource")
            }
            Self::Incomplete { next } => write!(
                f,
                "it stops before it names a resource; it continues with one of: {}",
                next.join(", ")
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Literal(String),
    Variable,
}

pub struct UriGrammar {
    shapes: Vec<Vec<Part>>,
    retired: Option<fn(&CairnResource) -> bool>,
}

impl UriGrammar {
    pub fn current() -> &'static UriGrammar {
        static CURRENT: OnceLock<UriGrammar> = OnceLock::new();
        CURRENT.get_or_init(|| UriGrammar::build(None))
    }

    pub fn without(retired: fn(&CairnResource) -> bool) -> UriGrammar {
        UriGrammar::build(Some(retired))
    }

    fn admits(&self, resource: &CairnResource) -> bool {
        self.retired.is_none_or(|retired| !retired(resource))
    }

    fn parses(&self, uri: &str) -> Option<CairnResource> {
        parse_uri(uri).filter(|resource| self.admits(resource))
    }

    fn build(retired: Option<fn(&CairnResource) -> bool>) -> UriGrammar {
        let mut grammar = UriGrammar {
            shapes: Vec::new(),
            retired,
        };
        let mut shapes: Vec<Vec<Part>> = Vec::new();
        let instances = every_resource_variant()
            .into_iter()
            .map(|sample| sample.resource)
            .chain(vocabulary_instances());
        for resource in instances {
            if !grammar.admits(&resource) {
                continue;
            }
            let uri = resource.to_uri();
            let Some(kind) = grammar.parses(&uri).map(|resource| resource.kind()) else {
                continue;
            };
            let Some(path) = uri.strip_prefix(SCHEME) else {
                continue;
            };
            let path = path.split('?').next().unwrap_or_default();
            let segments: Vec<&str> = path.split('/').collect();
            let shape = (0..segments.len())
                .map(|index| {
                    let takes_any_value = PROBES.iter().any(|probe| {
                        grammar
                            .parses(&substitute(&segments, index, probe))
                            .is_some_and(|resource| resource.kind() == kind)
                    });
                    if takes_any_value {
                        Part::Variable
                    } else {
                        Part::Literal(segments[index].to_string())
                    }
                })
                .collect::<Vec<_>>();
            if !shapes.contains(&shape) {
                shapes.push(shape);
            }
        }
        grammar.shapes = shapes;
        grammar
    }

    pub fn classify(&self, uri: &str) -> Result<CairnResource, UriRefusal> {
        self.parses(uri).ok_or_else(|| self.explain(uri))
    }

    fn explain(&self, uri: &str) -> UriRefusal {
        let Some(rest) = uri.strip_prefix(SCHEME) else {
            return UriRefusal::Malformed(MalformedUri::Scheme);
        };
        let path = rest.split('?').next().unwrap_or_default();
        if path.is_empty() {
            return UriRefusal::Malformed(MalformedUri::Empty);
        }
        let segments: Vec<&str> = path.split('/').collect();
        if let Some(index) = segments.iter().position(|segment| segment.is_empty()) {
            return UriRefusal::Malformed(MalformedUri::EmptySegment {
                position: index + 1,
            });
        }
        if let Some(segment) = segments
            .iter()
            .find(|segment| segment.contains('%') && decode_component(segment).is_err())
        {
            return UriRefusal::Malformed(MalformedUri::PercentEscape {
                segment: (*segment).to_string(),
            });
        }

        let thread = match segments.as_slice() {
            [crate::PROJECT_SCOPE, _, crate::thread_name::THREAD_MARKER, thread @ ..] => {
                Some(thread)
            }
            [crate::PROJECT_SCOPE, _, thread @ ..]
                if thread
                    .first()
                    .is_some_and(|name| crate::thread_name::is_flat_thread_name(name)) =>
            {
                Some(thread)
            }
            _ => None,
        };
        if let Some(thread) = thread {
            let Some(name) = thread.first() else {
                return UriRefusal::Malformed(MalformedUri::Incomplete { next: Vec::new() });
            };
            let culprit = if crate::thread_name::check_name(name).is_err() {
                Some(*name)
            } else {
                thread.last().copied()
            };
            return UriRefusal::Malformed(MalformedUri::InvalidValue {
                segment: culprit.map(str::to_string),
            });
        }

        let mut alive: Vec<&Vec<Part>> = self.shapes.iter().collect();
        for (index, segment) in segments.iter().enumerate() {
            let reaching: Vec<&Vec<Part>> = alive
                .iter()
                .copied()
                .filter(|shape| shape.len() > index)
                .collect();
            let literal: Vec<&Vec<Part>> = reaching
                .iter()
                .copied()
                .filter(|shape| matches!(&shape[index], Part::Literal(word) if word == segment))
                .collect();
            alive = if literal.is_empty() {
                reaching
                    .iter()
                    .copied()
                    .filter(|shape| shape[index] == Part::Variable)
                    .collect()
            } else {
                literal
            };
            if alive.is_empty() {
                let known = literals_at(&reaching, index);
                let nearest = nearest(segment, &known);
                return UriRefusal::Unknown(UnknownSegment {
                    parent: address(&segments[..index]),
                    segment: (*segment).to_string(),
                    known,
                    nearest,
                });
            }
        }

        let length = segments.len();
        let complete: Vec<&Vec<Part>> = alive
            .iter()
            .copied()
            .filter(|shape| shape.len() == length)
            .collect();
        if complete.is_empty() {
            return UriRefusal::Malformed(MalformedUri::Incomplete {
                next: literals_at(&alive, length),
            });
        }
        let culprits: BTreeSet<usize> = complete
            .iter()
            .flat_map(|shape| {
                shape
                    .iter()
                    .enumerate()
                    .filter(|(_, part)| **part == Part::Variable)
                    .map(|(index, _)| index)
            })
            .filter(|index| {
                PROBES
                    .iter()
                    .any(|probe| self.parses(&substitute(&segments, *index, probe)).is_some())
            })
            .collect();
        let segment = match culprits.iter().collect::<Vec<_>>().as_slice() {
            [only] => Some(segments[**only].to_string()),
            _ => None,
        };
        UriRefusal::Malformed(MalformedUri::InvalidValue { segment })
    }
}

pub fn classify_uri(uri: &str) -> Result<CairnResource, UriRefusal> {
    UriGrammar::current().classify(uri)
}

fn substitute(segments: &[&str], index: usize, value: &str) -> String {
    let mut probed = segments.to_vec();
    probed[index] = value;
    address(&probed)
}

fn address(segments: &[&str]) -> String {
    format!("{SCHEME}{}", segments.join("/"))
}

fn literals_at(shapes: &[&Vec<Part>], index: usize) -> Vec<String> {
    shapes
        .iter()
        .filter_map(|shape| match shape.get(index) {
            Some(Part::Literal(word)) => Some(word.clone()),
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn nearest(segment: &str, known: &[String]) -> Option<String> {
    let segment = segment.to_lowercase();
    let allowed = (segment.chars().count() / 3).max(1);
    known
        .iter()
        .map(|name| (edit_distance(&segment, &name.to_lowercase()), name))
        .filter(|(distance, _)| *distance <= allowed)
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, name)| name.clone())
}

fn edit_distance(left: &str, right: &str) -> usize {
    let left: Vec<char> = left.chars().collect();
    let right: Vec<char> = right.chars().collect();
    let width = right.len() + 1;
    let mut table = vec![0usize; (left.len() + 1) * width];
    for i in 0..=left.len() {
        table[i * width] = i;
    }
    for (j, cell) in table.iter_mut().enumerate().take(width) {
        *cell = j;
    }
    for i in 1..=left.len() {
        for j in 1..=right.len() {
            let cost = usize::from(left[i - 1] != right[j - 1]);
            let mut best = (table[(i - 1) * width + j] + 1)
                .min(table[i * width + j - 1] + 1)
                .min(table[(i - 1) * width + j - 1] + cost);
            if i > 1 && j > 1 && left[i - 1] == right[j - 2] && left[i - 2] == right[j - 1] {
                best = best.min(table[(i - 2) * width + j - 2] + 1);
            }
            table[i * width + j] = best;
        }
    }
    table[left.len() * width + right.len()]
}

#[cfg(test)]
mod tests;
