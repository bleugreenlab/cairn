pub mod api;
pub mod cli;
pub mod credentials;
pub mod manifest;
pub mod reachability;

pub fn comment_context(
    repository: &str,
    kind: &str,
    number: &str,
    author: &str,
    url: &str,
    text: &str,
) -> String {
    format!("Repository: {repository}\nGitHub {kind}: #{number}\nAuthor: @{author}\nURL: {url}\n\n{text}")
}
