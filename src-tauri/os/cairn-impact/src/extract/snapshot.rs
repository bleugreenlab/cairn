use crate::extract::diff::{safe_path, DiffError, FileDiff};
use std::collections::{BTreeMap, BTreeSet};

pub type Snapshot = BTreeMap<String, Vec<u8>>;

pub fn validate(files: &[FileDiff], before: &Snapshot, after: &Snapshot) -> Result<(), DiffError> {
    if before.keys().chain(after.keys()).any(|p| !safe_path(p)) {
        return Err(DiffError("unsafe snapshot path".into()));
    }
    let mut removed = BTreeSet::new();
    let mut inserted = BTreeSet::new();
    for file in files {
        let err = || {
            DiffError(format!(
                "patch does not match snapshots: {:?} -> {:?}",
                file.before, file.after
            ))
        };
        if file.before.is_none() && file.after.is_none() {
            return Err(err());
        }
        let source = match &file.before {
            Some(p) if file.copy || removed.insert(p) => before.get(p).ok_or_else(err)?.as_slice(),
            Some(_) => return Err(err()),
            None => &[],
        };
        let target = match &file.after {
            Some(p) if inserted.insert(p) => after.get(p).ok_or_else(err)?.as_slice(),
            Some(_) => return Err(err()),
            None => &[],
        };
        let old: Vec<_> = source.split_inclusive(|b| *b == b'\n').collect();
        let new: Vec<_> = target.split_inclusive(|b| *b == b'\n').collect();
        let (mut i, mut j) = (0, 0);
        for h in &file.hunks {
            let (a, b) = (h.before.offset(), h.after.offset());
            if old.get(i..a).ok_or_else(err)? != new.get(j..b).ok_or_else(err)? {
                return Err(err());
            }
            (i, j) = (a, b);
            for (kind, data) in &h.lines {
                if !matches!(kind, b' ' | b'+' | b'-') {
                    return Err(err());
                }
                if *kind != b'+' {
                    if old.get(i).copied() != Some(data.as_bytes()) {
                        return Err(err());
                    }
                    i += 1;
                }
                if *kind != b'-' {
                    if new.get(j).copied() != Some(data.as_bytes()) {
                        return Err(err());
                    }
                    j += 1;
                }
            }
            if i - a != h.before.count || j - b != h.after.count {
                return Err(err());
            }
        }
        if old.get(i..) != new.get(j..) {
            return Err(err());
        }
    }
    for (p, bytes) in before {
        if !removed.contains(p) && (inserted.contains(p) || after.get(p) != Some(bytes)) {
            return Err(DiffError(format!("patch omits before-side change: {p}")));
        }
    }
    for (p, bytes) in after {
        if !inserted.contains(p) && (removed.contains(p) || before.get(p) != Some(bytes)) {
            return Err(DiffError(format!("patch omits after-side change: {p}")));
        }
    }
    Ok(())
}
