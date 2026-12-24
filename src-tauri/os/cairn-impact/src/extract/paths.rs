pub(crate) fn normalize(path: &str) -> String {
    let path = path.replace('\\', "/");
    let mut parts = Vec::new();
    for part in path.trim().split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    parts.join("/")
}

pub(crate) fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

pub(crate) fn name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

fn split_name(path: &str) -> (&str, &str) {
    let name = name(path);
    match name.rfind('.') {
        Some(dot) if dot > 0 && dot + 1 < name.len() => name.split_at(dot),
        _ => (name, ""),
    }
}

pub(crate) fn extension(path: &str) -> &str {
    split_name(path).1.trim_start_matches('.')
}

pub(crate) fn join(dir: &str, rest: &str) -> String {
    match (dir, rest) {
        ("", path) | (path, "") => path.into(),
        (dir, rest) => format!("{dir}/{rest}"),
    }
}
