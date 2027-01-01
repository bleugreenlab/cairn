pub fn is_lockfile(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_lowercase();
    name.ends_with(".lock") || name.ends_with("-lock.json") || name.ends_with("lock.yaml")
}
