// WHY: build.rs also compiles this file by `#[path]`, so it may use only std outside
// tests. scripts/lib/executor-protocol-headings.ts implements the same grammar and
// landing rule, and fixtures/executor-protocol-ledger-cases.json holds the two to one
// table.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

pub const ANCHOR: &str = "EXECUTOR_PROTOCOL_VERSION";

const HEADING_WORD: &str = "Version ";

pub const PROVISIONAL: &str = "NEXT";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HeadingVersion {
    Bound(u64),
    Next,
}

pub fn heading(line: &str) -> Option<(HeadingVersion, Range<usize>)> {
    let doc = line.strip_prefix("///")?;
    let rest = doc
        .trim_start_matches([' ', '\t'])
        .strip_prefix(HEADING_WORD)?;
    let start = line.len() - rest.len();
    if let Some(after) = rest.strip_prefix(PROVISIONAL) {
        let boundary = after
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
        return boundary.then(|| (HeadingVersion::Next, start..start + PROVISIONAL.len()));
    }
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    let value = rest[..digits].parse().ok()?;
    Some((HeadingVersion::Bound(value), start..start + digits))
}

pub fn doc_block(text: &str, anchor: &str) -> Option<Range<usize>> {
    let lines: Vec<&str> = text.lines().collect();
    let declaration = lines.iter().position(|line| declares(line, anchor))?;
    let mut start = declaration;
    while start > 0 && lines[start - 1].trim_start().starts_with("///") {
        start -= 1;
    }
    Some(start..declaration)
}

fn declares(line: &str, anchor: &str) -> bool {
    line.trim_start()
        .strip_prefix("pub const ")
        .and_then(|rest| rest.strip_prefix(anchor))
        .is_some_and(|rest| rest.trim_start().starts_with(':'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockHeading<'a> {
    pub line_index: usize,
    pub line: &'a str,
    pub version: HeadingVersion,
    pub token: Range<usize>,
}

pub fn block_headings<'a>(text: &'a str, anchor: &str) -> Option<Vec<BlockHeading<'a>>> {
    let block = doc_block(text, anchor)?;
    Some(
        text.lines()
            .enumerate()
            .skip(block.start)
            .take(block.len())
            .filter_map(|(line_index, line)| {
                heading(line).map(|(version, token)| BlockHeading {
                    line_index,
                    line,
                    version,
                    token,
                })
            })
            .collect(),
    )
}

pub fn doc_paragraphs(text: &str, anchor: &str) -> Option<Vec<String>> {
    let block = doc_block(text, anchor)?;
    let mut paragraphs = Vec::new();
    let mut pending: Vec<&str> = Vec::new();
    for line in text.lines().skip(block.start).take(block.len()) {
        let blank = line
            .trim_start()
            .strip_prefix("///")
            .is_some_and(|rest| rest.trim().is_empty());
        if blank {
            if !pending.is_empty() {
                paragraphs.push(pending.join("\n"));
                pending.clear();
            }
        } else {
            pending.push(line);
        }
    }
    if !pending.is_empty() {
        paragraphs.push(pending.join("\n"));
    }
    Some(paragraphs)
}

pub fn literal(text: &str, anchor: &str) -> Option<(Range<usize>, u64)> {
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let start = offset;
        offset += line.len();
        if !declares(line, anchor) {
            continue;
        }
        let equals = line.find('=')?;
        let after = &line[equals + 1..];
        let value = after.trim_start();
        let digits = value.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || !value[digits..].trim_start().starts_with(';') {
            return None;
        }
        let at = start + equals + 1 + (after.len() - value.len());
        return Some((at..at + digits, value[..digits].parse().ok()?));
    }
    None
}

pub fn derive_version(text: &str, anchor: &str) -> Result<u64, String> {
    let headings = block_headings(text, anchor)
        .ok_or_else(|| format!("no `pub const {anchor}` declaration to derive"))?;
    let highest = highest_bound(&headings, anchor)?;
    match headings
        .iter()
        .filter(|heading| heading.version == HeadingVersion::Next)
        .count()
    {
        0 => Ok(highest),
        1 => Ok(highest + 1),
        many => Err(format!(
            "the doc block above `{anchor}` carries {many} `/// Version NEXT` headings; one \
             change takes one version, so fold them into one paragraph"
        )),
    }
}

fn highest_bound(headings: &[BlockHeading<'_>], anchor: &str) -> Result<u64, String> {
    headings
        .iter()
        .filter_map(|heading| match heading.version {
            HeadingVersion::Bound(value) => Some(value),
            HeadingVersion::Next => None,
        })
        .max()
        .ok_or_else(|| {
            format!(
                "the doc block above `{anchor}` has no `/// Version N` heading to derive it from"
            )
        })
}

pub const OLDER_EXECUTORS: &str = "Older executors:";

pub const RAISES_THE_MINIMUM: &str = "raises the minimum to this version, because";

const COMPATIBLE: &str = "compatible after a staged rollout, because";

const GATED_BY: &str = "gated by [`PeerFeature::";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OlderExecutors {
    Gate(String),
    Raise,
    Compatible,
}

pub fn older_executor_line(paragraph: &str) -> Result<Option<OlderExecutors>, String> {
    let mut found = Vec::new();
    for line in paragraph.lines() {
        let Some(text) = line.trim_start().strip_prefix("///") else {
            continue;
        };
        if let Some(rest) = text.trim_start().strip_prefix(OLDER_EXECUTORS) {
            found.push(rest.trim());
        }
    }
    let rest = match found.as_slice() {
        [] => return Ok(None),
        [one] => *one,
        many => {
            return Err(format!(
                "carries {} `{OLDER_EXECUTORS}` lines; one version is handled one way, so keep \
                 one",
                many.len()
            ))
        }
    };
    if let Some(after) = rest.strip_prefix(GATED_BY) {
        let name: String = after
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() && after[name.len()..].starts_with("`]") {
            return Ok(Some(OlderExecutors::Gate(name)));
        }
    } else if rest.starts_with(RAISES_THE_MINIMUM) {
        return Ok(Some(OlderExecutors::Raise));
    } else if rest.starts_with(COMPATIBLE) {
        return Ok(Some(OlderExecutors::Compatible));
    }
    Err(format!(
        "has an `{OLDER_EXECUTORS}` line that is neither `{GATED_BY}…`]` nor `{RAISES_THE_MINIMUM} …` nor `{COMPATIBLE} …`: \
         {rest}"
    ))
}

pub fn missing_older_executor_line(version: &str) -> String {
    format!(
        "Version {version} says what a runner gets wrong but not how it handles that older \
         executor: name a gate ([`PeerFeature::…`]), '{RAISES_THE_MINIMUM} …', or '{COMPATIBLE} …'. A bump that \
         changes what a check verdict means needs one even when no new wire field carries the \
         change."
    )
}

pub fn version_paragraphs(text: &str, anchor: &str) -> Result<Vec<(u64, String, String)>, String> {
    let derived = derive_version(text, anchor)?;
    let paragraphs = doc_paragraphs(text, anchor)
        .ok_or_else(|| format!("no `pub const {anchor}` declaration to derive"))?;
    Ok(paragraphs
        .into_iter()
        .filter_map(|paragraph| {
            let first = paragraph.lines().next()?;
            let (version, _) = heading(first)?;
            Some(match version {
                HeadingVersion::Bound(value) => (value, value.to_string(), paragraph),
                HeadingVersion::Next => (derived, PROVISIONAL.to_string(), paragraph),
            })
        })
        .collect())
}

pub fn derive_min_version(text: &str, anchor: &str) -> Result<u64, String> {
    let mut read = Vec::new();
    for (version, label, paragraph) in version_paragraphs(text, anchor)? {
        let line = older_executor_line(&paragraph)
            .map_err(|error| format!("the Version {label} paragraph {error}"))?;
        read.push((version, label, line));
    }
    let min = read
        .iter()
        .filter(|(_, _, line)| *line == Some(OlderExecutors::Raise))
        .map(|(version, _, _)| *version)
        .max()
        .ok_or_else(|| {
            format!(
                "no paragraph above `{anchor}` carries `{OLDER_EXECUTORS} {RAISES_THE_MINIMUM} …`, \
                 so the oldest executor a runner accepts cannot be derived"
            )
        })?;
    for (version, label, line) in &read {
        match line {
            None if *version > min => return Err(missing_older_executor_line(label)),
            Some(OlderExecutors::Gate(name)) if *version <= min => {
                return Err(format!(
                    "the Version {label} paragraph is gated by `PeerFeature::{name}`, but the \
                     minimum is {min}, so no runner meets an executor that predates it; delete the \
                     gate line and the variant with the raise"
                ))
            }
            _ => {}
        }
    }
    Ok(min)
}

fn paragraph_at(text: &str, line_index: usize) -> String {
    text.lines()
        .skip(line_index)
        .take_while(|line| {
            line.trim_start()
                .strip_prefix("///")
                .is_some_and(|rest| !rest.trim().is_empty())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn authored_older_executors(
    branch: &str,
    destination: &str,
    anchor: &str,
) -> Result<Option<OlderExecutors>, String> {
    let Some(binding) = plan_binding(branch, destination, anchor)? else {
        return Ok(None);
    };
    let label = render(binding.authored);
    match older_executor_line(&paragraph_at(branch, binding.line_index)) {
        Ok(Some(line)) => Ok(Some(line)),
        Ok(None) => Err(missing_older_executor_line(&label)),
        Err(error) => Err(format!("the Version {label} paragraph {error}")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadingBinding {
    pub line_index: usize,
    pub authored: HeadingVersion,
    pub bound: u64,
}

impl HeadingBinding {
    pub fn rewrites(&self) -> bool {
        self.authored != HeadingVersion::Bound(self.bound)
    }
}

fn lines_by_version<'a>(
    headings: &[BlockHeading<'a>],
) -> BTreeMap<HeadingVersion, BTreeSet<&'a str>> {
    let mut grouped: BTreeMap<HeadingVersion, BTreeSet<&str>> = BTreeMap::new();
    for heading in headings {
        grouped
            .entry(heading.version)
            .or_default()
            .insert(heading.line);
    }
    grouped
}

pub fn plan_binding(
    branch: &str,
    destination: &str,
    anchor: &str,
) -> Result<Option<HeadingBinding>, String> {
    let dest_headings = block_headings(destination, anchor)
        .ok_or_else(|| format!("the destination declares no `pub const {anchor}`"))?;
    let branch_headings = block_headings(branch, anchor)
        .ok_or_else(|| format!("the branch declares no `pub const {anchor}`"))?;
    if dest_headings
        .iter()
        .any(|heading| heading.version == HeadingVersion::Next)
    {
        return Err(format!(
            "the destination carries an unbound `/// Version NEXT` heading above `{anchor}`; only \
             a landing binds one, so the destination must be repaired first"
        ));
    }
    let destination_version = derive_version(destination, anchor)?;
    derive_version(branch, anchor)?;

    let dest_lines = lines_by_version(&dest_headings);
    let branch_lines = lines_by_version(&branch_headings);
    let mut authored: Vec<&BlockHeading<'_>> = Vec::new();
    for (version, lines) in &branch_lines {
        let empty = BTreeSet::new();
        let theirs = dest_lines.get(version).unwrap_or(&empty);
        let added: BTreeSet<&str> = lines.difference(theirs).copied().collect();
        let replaced = theirs.difference(lines).count();
        if added.is_empty() || added.len() <= replaced {
            continue;
        }
        if replaced > 0 {
            return Err(format!(
                "this branch both rewords and adds a `/// Version {}` heading, so which one it \
                 authored cannot be told apart; keep the destination's heading line as it is and \
                 head the branch's own paragraph `/// Version NEXT`",
                render(*version)
            ));
        }
        authored.extend(
            branch_headings
                .iter()
                .filter(|heading| heading.version == *version && added.contains(heading.line)),
        );
    }
    match authored.as_slice() {
        [] => Ok(None),
        [heading] => Ok(Some(HeadingBinding {
            line_index: heading.line_index,
            authored: heading.version,
            bound: destination_version + 1,
        })),
        many => Err(format!(
            "this branch adds {} version headings above `{anchor}` ({}); one change takes one \
             version, so fold them into a single `/// Version NEXT` paragraph",
            many.len(),
            many.iter()
                .map(|heading| format!("`{}`", heading.line.trim()))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

fn render(version: HeadingVersion) -> String {
    match version {
        HeadingVersion::Bound(value) => value.to_string(),
        HeadingVersion::Next => PROVISIONAL.to_string(),
    }
}

pub fn apply_binding(
    branch: &str,
    binding: &HeadingBinding,
    anchor: &str,
) -> Result<String, String> {
    let mut bound = rewrite_heading(branch, binding)?;
    if let Some((range, _)) = literal(&bound, anchor) {
        bound.replace_range(range, &binding.bound.to_string());
    }
    Ok(bound)
}

fn rewrite_heading(branch: &str, binding: &HeadingBinding) -> Result<String, String> {
    let mut out = String::with_capacity(branch.len() + 4);
    let mut rewritten = false;
    for (index, line) in branch.split_inclusive('\n').enumerate() {
        if index != binding.line_index {
            out.push_str(line);
            continue;
        }
        let Some((version, token)) = heading(line) else {
            return Err(format!(
                "line {} is not the version heading the binding was planned for",
                index + 1
            ));
        };
        if version != binding.authored {
            return Err(format!(
                "line {} heads `{}`, not the `{}` the binding was planned for",
                index + 1,
                render(version),
                render(binding.authored)
            ));
        }
        out.push_str(&line[..token.start]);
        out.push_str(&binding.bound.to_string());
        out.push_str(&line[token.end..]);
        rewritten = true;
    }
    if !rewritten {
        return Err(format!(
            "the branch has no line {} to bind",
            binding.line_index + 1
        ));
    }
    Ok(out)
}

pub fn landed_invariant(landed: &str, destination: &str, anchor: &str) -> Result<(), String> {
    let headings = block_headings(landed, anchor)
        .ok_or_else(|| format!("the landing declares no `pub const {anchor}`"))?;
    if headings
        .iter()
        .any(|heading| heading.version == HeadingVersion::Next)
    {
        return Err(format!(
            "the landing still carries `/// Version NEXT` above `{anchor}`"
        ));
    }
    let dest_headings = block_headings(destination, anchor)
        .ok_or_else(|| format!("the destination declares no `pub const {anchor}`"))?;
    // WHY: Not derive_version: a merge outside Cairn can leave the destination
    // carrying NEXT, and the landing that binds that heading must still pass.
    let dest = highest_bound(&dest_headings, anchor)?;
    let landed_version = derive_version(landed, anchor)?;
    if let Some((_, written)) = literal(landed, anchor) {
        if written != landed_version {
            return Err(format!(
                "the landing writes `{anchor}` = {written}, but its paragraphs derive \
                 {landed_version}"
            ));
        }
    }
    let dest_versions: BTreeSet<HeadingVersion> = dest_headings
        .into_iter()
        .map(|heading| heading.version)
        .filter(|version| *version != HeadingVersion::Next)
        .collect();
    let new_versions: BTreeSet<HeadingVersion> = headings
        .iter()
        .map(|heading| heading.version)
        .filter(|version| !dest_versions.contains(version))
        .collect();
    let next = HeadingVersion::Bound(dest + 1);
    let moved_by_one = landed_version == dest + 1 && new_versions == BTreeSet::from([next]);
    let unmoved = landed_version == dest && new_versions.is_empty();
    if moved_by_one || unmoved {
        return Ok(());
    }
    Err(format!(
        "the landing would derive `{anchor}` = {landed_version} on a destination at {dest}, \
         heading {} version(s) the destination does not; a landing adds at most version {}",
        new_versions.len(),
        dest + 1
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Fixture {
        derivation: Vec<Derivation>,
        cases: Vec<Case>,
    }

    #[derive(serde::Deserialize)]
    struct Derivation {
        name: String,
        source: String,
        version: Option<u64>,
        min: Option<u64>,
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Case {
        name: String,
        branch: String,
        dest: String,
        ok: bool,
        binds_to: Option<u64>,
        older_executor: Option<String>,
    }

    fn fixture() -> Fixture {
        serde_json::from_str(include_str!(
            "../../../../fixtures/executor-protocol-ledger-cases.json"
        ))
        .expect("the shared ledger fixture parses")
    }

    #[test]
    fn the_derivation_agrees_with_the_typescript_reader_on_every_shared_case() {
        for case in fixture().derivation {
            assert_eq!(
                derive_version(&case.source, ANCHOR).ok(),
                case.version,
                "{}",
                case.name
            );
            assert_eq!(
                derive_min_version(&case.source, ANCHOR).ok(),
                case.min,
                "{} (min)",
                case.name
            );
        }
    }

    #[test]
    fn the_older_executor_rule_agrees_with_the_typescript_check_on_every_shared_case() {
        for case in fixture().cases {
            if !case.ok {
                assert_eq!(case.older_executor, None, "{}", case.name);
                continue;
            }
            let verdict = match authored_older_executors(&case.branch, &case.dest, ANCHOR) {
                Ok(None) => None,
                Ok(Some(OlderExecutors::Gate(_))) => Some("gate"),
                Ok(Some(OlderExecutors::Raise)) => Some("raise"),
                Ok(Some(OlderExecutors::Compatible)) => Some("compatible"),
                Err(_) => Some("refused"),
            };
            assert_eq!(verdict, case.older_executor.as_deref(), "{}", case.name);
        }
    }

    #[test]
    fn an_older_executor_line_reads_a_gate_a_raise_or_refuses() {
        assert_eq!(
            older_executor_line(
                "/// Version 9 adds x.\n/// Older executors: gated by [`PeerFeature::X`]."
            ),
            Ok(Some(OlderExecutors::Gate("X".into())))
        );
        assert_eq!(
            older_executor_line(
                "/// Version 9 adds x.\n/// Older executors: raises the minimum to this version, because\n/// none run it."
            ),
            Ok(Some(OlderExecutors::Raise))
        );
        assert_eq!(
            older_executor_line("/// Older executors: compatible after a staged rollout, because the previous runner no longer sends the field."),
            Ok(Some(OlderExecutors::Compatible))
        );
        assert_eq!(older_executor_line("/// Version 9 adds x."), Ok(None));
        older_executor_line("/// Older executors: are fine.").unwrap_err();
        older_executor_line("/// Older executors: gated by [`PeerFeature::`].").unwrap_err();
    }

    #[test]
    fn the_landing_rule_agrees_with_the_typescript_check_on_every_shared_case() {
        for case in fixture().cases {
            let planned = plan_binding(&case.branch, &case.dest, ANCHOR);
            assert_eq!(planned.is_ok(), case.ok, "{}: {planned:?}", case.name);
            if let Ok(binding) = planned {
                assert_eq!(binding.map(|b| b.bound), case.binds_to, "{}", case.name);
            }
        }
    }

    #[test]
    fn a_bound_heading_reads_the_next_version_and_the_landing_holds_the_invariant() {
        let dest = "/// Version 140 is main's.\n///\n/// Version 141 adds y.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";
        let branch = "/// Version 140 is main's.\n///\n/// Version 141 adds y.\n///\n/// Version NEXT (cairn/5222) adds x.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";
        assert_eq!(derive_version(branch, ANCHOR), Ok(142));
        let binding = plan_binding(branch, dest, ANCHOR).unwrap().unwrap();
        assert!(binding.rewrites());
        let bound = apply_binding(branch, &binding, ANCHOR).unwrap();
        assert!(bound.contains("/// Version 142 (cairn/5222) adds x.\n"));
        assert_eq!(bound.len(), branch.len() - 1);
        assert_eq!(derive_version(&bound, ANCHOR), Ok(142));
        assert_eq!(landed_invariant(&bound, dest, ANCHOR), Ok(()));
        assert!(
            landed_invariant(branch, dest, ANCHOR).is_err(),
            "NEXT never lands"
        );
        let again = plan_binding(&bound, dest, ANCHOR).unwrap().unwrap();
        assert!(!again.rewrites());
    }

    #[test]
    fn a_written_literal_moves_with_its_heading_and_must_agree() {
        let dest = "/// Version 141 adds y.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 141;\n";
        let branch = "/// Version 141 adds y.\n///\n/// Version 141 adds x.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 141;\n";
        assert_eq!(literal(dest, ANCHOR).map(|(_, value)| value), Some(141));
        assert_eq!(
            literal(
                "pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n",
                ANCHOR
            ),
            None
        );
        let binding = plan_binding(branch, dest, ANCHOR).unwrap().unwrap();
        let bound = apply_binding(branch, &binding, ANCHOR).unwrap();
        assert!(
            bound.ends_with(
                "/// Version 142 adds x.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 142;\n"
            ),
            "{bound}"
        );
        assert_eq!(landed_invariant(&bound, dest, ANCHOR), Ok(()));
        let disagreeing = bound.replace("u32 = 142;", "u32 = 141;");
        landed_invariant(&disagreeing, dest, ANCHOR).unwrap_err();
    }

    #[test]
    fn a_destination_left_carrying_next_is_repaired_by_binding_it() {
        let tail =
            "pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";
        let dest = format!("/// Version 157 a.\n///\n/// Version NEXT (cairn/8) b.\n{tail}");
        let bound = dest.replace("Version NEXT", "Version 158");
        assert_eq!(landed_invariant(&bound, &dest, ANCHOR), Ok(()));
        landed_invariant(&dest, &dest, ANCHOR).unwrap_err();
        landed_invariant(&dest.replace("Version NEXT", "Version 159"), &dest, ANCHOR).unwrap_err();
    }

    #[test]
    fn paragraphs_are_the_blank_separated_runs_of_the_block() {
        let text = "//! crate\n\n/// Version 1 a,\n/// continued.\n///\n/// cairn/2 does not move it.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 1;\n";
        assert_eq!(
            doc_paragraphs(text, ANCHOR).unwrap(),
            vec![
                "/// Version 1 a,\n/// continued.".to_string(),
                "/// cairn/2 does not move it.".to_string()
            ]
        );
    }
}
