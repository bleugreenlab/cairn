//! Base-vs-head API delta extraction and canonical `CheckInSymbolDelta` builder.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::cargo_graph::WorkspaceLayout;
use super::parser::{ParsedRustFile, Visibility};

/// Hyper-common Rust method/function names that collide across unrelated types;
/// only flag arity changes on these when qualified by an explicit owner type without `self`.
pub const COMMON_FN_NAMES: &[&str] = &[
    "new",
    "default",
    "from",
    "try_from",
    "into",
    "try_into",
    "get",
    "set",
    "run",
    "build",
    "read",
    "write",
    "open",
    "close",
    "load",
    "save",
    "push",
    "pop",
    "len",
    "is_empty",
    "parse",
    "format",
    "fmt",
    "eq",
    "ne",
    "cmp",
    "partial_cmp",
    "clone",
    "drop",
    "call",
    "send",
    "recv",
    "start",
    "stop",
    "init",
    "check",
    "test",
    "next",
    "iter",
    "into_iter",
    "insert",
    "remove",
    "delete",
    "update",
    "create",
    "list",
    "find",
    "search",
    "query",
    "exec",
    "execute",
    "apply",
    "render",
    "handle",
    "dispatch",
    "process",
    "validate",
    "verify",
    "resolve",
    "encode",
    "decode",
    "serialize",
    "deserialize",
    "finish",
    "flush",
    "clear",
    "reset",
    "count",
    "contains",
    "map",
    "filter",
    "ok",
    "err",
    "some",
    "none",
    "with",
    "of",
    "as_ref",
    "as_mut",
    "deref",
    "add",
    "sub",
    "mul",
    "div",
    "min",
    "max",
    "sum",
    "collect",
    "join",
    "split",
    "trim",
    "strip",
    "replace",
    "match",
    "matches",
    "emit",
    "log",
    "info",
    "warn",
    "error",
    "debug",
    "trace",
    "print",
    "println",
    "append",
    "extend",
    "drain",
    "retain",
    "sort",
    "sort_by",
    "dedup",
    "first",
    "last",
    "take",
    "put",
    "fetch",
    "store",
    "commit",
    "abort",
    "cancel",
    "wait",
    "poll",
    "spawn",
    "sleep",
    "now",
    "elapsed",
    "connect",
    "bind",
    "listen",
    "accept",
    "shutdown",
    "status",
    "state",
    "config",
    "options",
    "client",
    "server",
    "path",
    "name",
    "id",
    "key",
    "value",
    "kind",
    "type",
    "label",
    "body",
    "text",
    "data",
    "bytes",
    "lines",
    "items",
    "entries",
    "rows",
    "fields",
    "args",
    "params",
    "result",
    "output",
    "input",
    "source",
    "target",
    "parent",
    "child",
    "root",
    "head",
    "base",
    "diff",
    "patch",
    "merge",
    "index",
    "lookup",
    "scan",
    "walk",
    "visit",
    "enter",
    "exit",
    "begin",
    "end",
    "step",
    "tick",
    "advance",
    "resume",
    "pause",
    "record",
    "report",
    "summary",
    "env",
    "ctx",
    "context",
    "scope",
    "lock",
    "unlock",
    "acquire",
    "release",
    "register",
    "unregister",
    "subscribe",
    "unsubscribe",
    "notify",
    "publish",
    "request",
    "response",
    "reply",
    "answer",
    "ask",
    "confirm",
    "reject",
    "approve",
    "deny",
    "allow",
    "block",
    "grant",
    "revoke",
    "claim",
    "mark",
    "set_up",
    "setup",
    "teardown",
    "cleanup",
    "prepare",
    "refresh",
    "reload",
    "sync",
    "flush_all",
    "to_string",
    "to_vec",
    "to_owned",
    "as_str",
    "as_bytes",
    "unwrap",
    "expect",
    "unwrap_or",
    "unwrap_or_else",
    "map_err",
    "and_then",
];

pub fn is_common_fn_name(name: &str) -> bool {
    COMMON_FN_NAMES.contains(&name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructDelta {
    /// Struct name, or `Enum::Variant` for struct-variant field changes.
    pub name: String,
    pub crate_name: String,
    pub source_path: String,
    pub added_fields: Vec<String>,
    pub removed_fields: Vec<String>,
    pub all_head_fields: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumDelta {
    pub name: String,
    pub crate_name: String,
    pub source_path: String,
    pub added_variants: Vec<String>,
    pub removed_variants: Vec<String>,
    pub all_head_variants: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FnArityDelta {
    pub name: String,
    pub owner_type: Option<String>,
    pub has_self: bool,
    pub crate_name: String,
    pub source_path: String,
    pub old_arity: usize,
    pub new_arity: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedSymbol {
    pub kind: String,
    pub owner: Option<String>,
    pub name: String,
    pub crate_name: String,
    pub source_path: String,
}

#[derive(Debug, Clone, Default)]
pub struct ApiDeltas {
    pub structs: Vec<StructDelta>,
    pub enums: Vec<EnumDelta>,
    pub fn_arities: Vec<FnArityDelta>,
    pub removed: Vec<RemovedSymbol>,
}

impl ApiDeltas {
    /// Sorted unique leaf symbols relevant for reverse-importer pre-filtering.
    pub fn changed_symbols(&self) -> Vec<String> {
        let mut syms = BTreeSet::new();
        for d in &self.structs {
            let leaf = d.name.rsplit("::").next().unwrap_or(&d.name);
            syms.insert(leaf.to_string());
            if let Some((owner, _)) = d.name.split_once("::") {
                syms.insert(owner.to_string());
            }
        }
        for d in &self.enums {
            syms.insert(d.name.clone());
        }
        for d in &self.fn_arities {
            syms.insert(d.name.clone());
            if let Some(ref owner) = d.owner_type {
                syms.insert(owner.clone());
            }
        }
        for r in &self.removed {
            if r.kind == "enum_variant" || r.owner.is_some() {
                syms.insert(r.name.clone());
                if let Some(ref owner) = r.owner {
                    syms.insert(owner.clone());
                }
            }
        }
        syms.into_iter().collect()
    }

    /// Crates directly owning any API delta.
    pub fn delta_crates(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for d in &self.structs {
            out.insert(d.crate_name.clone());
        }
        for d in &self.enums {
            out.insert(d.crate_name.clone());
        }
        for d in &self.fn_arities {
            out.insert(d.crate_name.clone());
        }
        for r in &self.removed {
            out.insert(r.crate_name.clone());
        }
        out
    }

    /// Transitive reverse-dependency crates affected by any API delta.
    pub fn affected_crates(&self, layout: &WorkspaceLayout) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for c in self.delta_crates() {
            if let Some(rev) = layout.transitive_reverse_deps.get(&c) {
                out.extend(rev.iter().cloned());
            } else {
                out.insert(c);
            }
        }
        out
    }

    /// Render the concise `### Patch API Delta` markdown bullet list.
    pub fn render_summary(&self) -> String {
        let mut lines = Vec::new();
        for d in self.structs.iter().take(15) {
            let mut parts = Vec::new();
            if !d.added_fields.is_empty() {
                parts.push(format!("+{}", d.added_fields.join(",+")));
            }
            if !d.removed_fields.is_empty() {
                parts.push(format!("-{}", d.removed_fields.join(",-")));
            }
            lines.push(format!(
                "- struct `{}` ({}): {}",
                d.name,
                d.source_path,
                parts.join(" ")
            ));
        }
        for d in self.enums.iter().take(15) {
            let mut parts = Vec::new();
            if !d.added_variants.is_empty() {
                parts.push(format!("+{}", d.added_variants.join(",+")));
            }
            if !d.removed_variants.is_empty() {
                parts.push(format!("-{}", d.removed_variants.join(",-")));
            }
            lines.push(format!(
                "- enum `{}` ({}): {}",
                d.name,
                d.source_path,
                parts.join(" ")
            ));
        }
        for d in self.fn_arities.iter().take(15) {
            let owner = d
                .owner_type
                .as_deref()
                .map(|o| format!("{o}::"))
                .unwrap_or_default();
            lines.push(format!(
                "- fn `{owner}{}` ({}): arity {} -> {}",
                d.name, d.source_path, d.old_arity, d.new_arity
            ));
        }
        for r in self.removed.iter().take(15) {
            let owner = r
                .owner
                .as_deref()
                .map(|o| format!("{o}::"))
                .unwrap_or_default();
            lines.push(format!(
                "- removed {} `{owner}{}` ({})",
                r.kind, r.name, r.source_path
            ));
        }
        lines.join("\n")
    }
}

/// Qualified modified/removed API symbol recorded in `CheckInSymbolDelta`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModifiedApiSymbol {
    pub crate_name: String,
    pub source_path: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub name: String,
}

/// Canonical per-PR structural symbol delta persisted alongside Check-In risk
/// evaluations and consumed by `compute_structural_coupling`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckInSymbolDelta {
    pub base_commit_sha: String,
    pub head_sha: String,
    pub edited_files: Vec<String>,
    pub edited_crates: Vec<String>,
    pub modified_api_symbols: Vec<ModifiedApiSymbol>,
    pub reverse_importer_files: Vec<String>,
    pub reverse_importer_crates: Vec<String>,
    pub file_crate_map: BTreeMap<String, String>,
    /// Source-qualified verified reverse-importer files keyed by edited source file path.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reverse_importers_by_source_file: BTreeMap<String, Vec<String>>,
    /// Source-qualified verified reverse-importer files keyed by edited crate name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reverse_importers_by_crate: BTreeMap<String, Vec<String>>,
}

/// Compute base-vs-head API deltas across edited Rust files.
pub fn compute_api_deltas<'a>(
    edited: impl IntoIterator<
        Item = (
            &'a str,
            Option<&'a ParsedRustFile>,
            Option<&'a ParsedRustFile>,
            Option<&'a str>,
        ),
    >,
) -> ApiDeltas {
    let mut deltas = ApiDeltas::default();

    for (path, base_opt, head_opt, crate_opt) in edited {
        let (Some(base_pf), Some(head_pf), Some(crate_name)) = (base_opt, head_opt, crate_opt)
        else {
            continue;
        };

        // 1. Structs
        let base_structs: BTreeMap<&str, _> = base_pf
            .structs
            .iter()
            .filter(|s| !s.in_cfg_test)
            .map(|s| (s.name.as_str(), s))
            .collect();
        let head_structs: BTreeMap<&str, _> = head_pf
            .structs
            .iter()
            .filter(|s| !s.in_cfg_test)
            .map(|s| (s.name.as_str(), s))
            .collect();

        for (name, bs) in &base_structs {
            if let Some(hs) = head_structs.get(name) {
                if !bs.fields.is_empty() && !hs.fields.is_empty() {
                    let bset: BTreeSet<&str> = bs.fields.iter().map(String::as_str).collect();
                    let hset: BTreeSet<&str> = hs.fields.iter().map(String::as_str).collect();
                    let added: Vec<String> = hs
                        .fields
                        .iter()
                        .filter(|f| !bset.contains(f.as_str()))
                        .cloned()
                        .collect();
                    let removed: Vec<String> = bs
                        .fields
                        .iter()
                        .filter(|f| !hset.contains(f.as_str()))
                        .cloned()
                        .collect();
                    if !added.is_empty() || !removed.is_empty() {
                        deltas.structs.push(StructDelta {
                            name: (*name).to_string(),
                            crate_name: crate_name.to_string(),
                            source_path: path.to_string(),
                            added_fields: added,
                            removed_fields: removed,
                            all_head_fields: hs.fields.clone(),
                        });
                    }
                }
            } else if bs.vis.is_public() {
                deltas.removed.push(RemovedSymbol {
                    kind: "struct".to_string(),
                    owner: None,
                    name: (*name).to_string(),
                    crate_name: crate_name.to_string(),
                    source_path: path.to_string(),
                });
            }
        }

        // 2. Enums and struct-variant field diffs
        let base_enums: BTreeMap<&str, _> = base_pf
            .enums
            .iter()
            .filter(|e| !e.in_cfg_test)
            .map(|e| (e.name.as_str(), e))
            .collect();
        let head_enums: BTreeMap<&str, _> = head_pf
            .enums
            .iter()
            .filter(|e| !e.in_cfg_test)
            .map(|e| (e.name.as_str(), e))
            .collect();

        for (name, be) in &base_enums {
            if let Some(he) = head_enums.get(name) {
                let b_vars: BTreeMap<&str, _> =
                    be.variants.iter().map(|v| (v.name.as_str(), v)).collect();
                let h_vars: BTreeMap<&str, _> =
                    he.variants.iter().map(|v| (v.name.as_str(), v)).collect();

                let added_v: Vec<String> = he
                    .variants
                    .iter()
                    .filter(|v| !b_vars.contains_key(v.name.as_str()))
                    .map(|v| v.name.clone())
                    .collect();
                let removed_v: Vec<String> = be
                    .variants
                    .iter()
                    .filter(|v| !h_vars.contains_key(v.name.as_str()))
                    .map(|v| v.name.clone())
                    .collect();

                if !added_v.is_empty() || !removed_v.is_empty() {
                    deltas.enums.push(EnumDelta {
                        name: (*name).to_string(),
                        crate_name: crate_name.to_string(),
                        source_path: path.to_string(),
                        added_variants: added_v,
                        removed_variants: removed_v.clone(),
                        all_head_variants: he.variants.iter().map(|v| v.name.clone()).collect(),
                    });
                }
                if be.vis.is_non_private() {
                    for rv in removed_v {
                        deltas.removed.push(RemovedSymbol {
                            kind: "enum_variant".to_string(),
                            owner: Some((*name).to_string()),
                            name: rv,
                            crate_name: crate_name.to_string(),
                            source_path: path.to_string(),
                        });
                    }
                }
                // Struct-variant field diffs (e.g. `Enum::Variant { a, b }`)
                for (vname, bv) in &b_vars {
                    if let Some(hv) = h_vars.get(vname) {
                        if !bv.fields.is_empty() && !hv.fields.is_empty() {
                            let bf: BTreeSet<&str> = bv.fields.iter().map(String::as_str).collect();
                            let hf: BTreeSet<&str> = hv.fields.iter().map(String::as_str).collect();
                            let added: Vec<String> = hv
                                .fields
                                .iter()
                                .filter(|f| !bf.contains(f.as_str()))
                                .cloned()
                                .collect();
                            let removed: Vec<String> = bv
                                .fields
                                .iter()
                                .filter(|f| !hf.contains(f.as_str()))
                                .cloned()
                                .collect();
                            if !added.is_empty() || !removed.is_empty() {
                                deltas.structs.push(StructDelta {
                                    name: format!("{name}::{vname}"),
                                    crate_name: crate_name.to_string(),
                                    source_path: path.to_string(),
                                    added_fields: added,
                                    removed_fields: removed,
                                    all_head_fields: hv.fields.clone(),
                                });
                            }
                        }
                    }
                }
            } else if be.vis.is_public() {
                deltas.removed.push(RemovedSymbol {
                    kind: "enum".to_string(),
                    owner: None,
                    name: (*name).to_string(),
                    crate_name: crate_name.to_string(),
                    source_path: path.to_string(),
                });
            }
        }

        // 3. Function arities & removed pub functions
        type FnKey = (Option<String>, String, bool);
        let mut base_fns: BTreeMap<FnKey, (BTreeSet<usize>, bool)> = BTreeMap::new();
        for f in &base_pf.fns {
            if f.in_cfg_test || f.is_test_fn || f.is_trait_impl {
                continue;
            }
            let entry = base_fns
                .entry((f.owner_type.clone(), f.name.clone(), f.has_self))
                .or_insert_with(|| (BTreeSet::new(), false));
            entry.0.insert(f.explicit_arity);
            if f.vis.is_public() {
                entry.1 = true;
            }
        }
        let mut head_fns: BTreeMap<FnKey, BTreeSet<usize>> = BTreeMap::new();
        for f in &head_pf.fns {
            if f.in_cfg_test || f.is_test_fn || f.is_trait_impl {
                continue;
            }
            head_fns
                .entry((f.owner_type.clone(), f.name.clone(), f.has_self))
                .or_default()
                .insert(f.explicit_arity);
        }

        for ((owner, fname, has_self), (b_arities, was_pub)) in &base_fns {
            if let Some(h_arities) = head_fns.get(&(owner.clone(), fname.clone(), *has_self)) {
                if b_arities.len() == 1 && h_arities.len() == 1 {
                    let old_a = *b_arities.iter().next().unwrap();
                    let new_a = *h_arities.iter().next().unwrap();
                    if old_a != new_a {
                        if is_common_fn_name(fname) && (owner.is_none() || *has_self) {
                            continue;
                        }
                        deltas.fn_arities.push(FnArityDelta {
                            name: fname.clone(),
                            owner_type: owner.clone(),
                            has_self: *has_self,
                            crate_name: crate_name.to_string(),
                            source_path: path.to_string(),
                            old_arity: old_a,
                            new_arity: new_a,
                        });
                    }
                }
            } else if *was_pub {
                deltas.removed.push(RemovedSymbol {
                    kind: "fn".to_string(),
                    owner: owner.clone(),
                    name: fname.clone(),
                    crate_name: crate_name.to_string(),
                    source_path: path.to_string(),
                });
            }
        }

        // 4. Removed pub const / type / trait
        let head_others: BTreeSet<(&str, &str)> = head_pf
            .others
            .iter()
            .filter(|o| !o.in_cfg_test)
            .map(|o| (o.kind.as_str(), o.name.as_str()))
            .collect();
        for o in &base_pf.others {
            if o.in_cfg_test || o.vis != Visibility::Public {
                continue;
            }
            if !matches!(o.kind.as_str(), "const" | "type" | "trait") {
                continue;
            }
            if !head_others.contains(&(o.kind.as_str(), o.name.as_str())) {
                deltas.removed.push(RemovedSymbol {
                    kind: o.kind.clone(),
                    owner: None,
                    name: o.name.clone(),
                    crate_name: crate_name.to_string(),
                    source_path: path.to_string(),
                });
            }
        }
    }

    deltas
}

/// Convert `ApiDeltas` into the canonical sorted `Vec<ModifiedApiSymbol>` list.
pub fn modified_api_symbols_from_deltas(deltas: &ApiDeltas) -> Vec<ModifiedApiSymbol> {
    let mut set = BTreeSet::new();
    for d in &deltas.structs {
        if let Some((owner, var)) = d.name.split_once("::") {
            set.insert(ModifiedApiSymbol {
                crate_name: d.crate_name.clone(),
                source_path: d.source_path.clone(),
                kind: "enum_variant".to_string(),
                owner: Some(owner.to_string()),
                name: var.to_string(),
            });
        } else {
            set.insert(ModifiedApiSymbol {
                crate_name: d.crate_name.clone(),
                source_path: d.source_path.clone(),
                kind: "struct".to_string(),
                owner: None,
                name: d.name.clone(),
            });
        }
    }
    for d in &deltas.enums {
        set.insert(ModifiedApiSymbol {
            crate_name: d.crate_name.clone(),
            source_path: d.source_path.clone(),
            kind: "enum".to_string(),
            owner: None,
            name: d.name.clone(),
        });
    }
    for d in &deltas.fn_arities {
        set.insert(ModifiedApiSymbol {
            crate_name: d.crate_name.clone(),
            source_path: d.source_path.clone(),
            kind: "fn".to_string(),
            owner: d.owner_type.clone(),
            name: d.name.clone(),
        });
    }
    for r in &deltas.removed {
        set.insert(ModifiedApiSymbol {
            crate_name: r.crate_name.clone(),
            source_path: r.source_path.clone(),
            kind: r.kind.clone(),
            owner: r.owner.clone(),
            name: r.name.clone(),
        });
    }
    set.into_iter().collect()
}
