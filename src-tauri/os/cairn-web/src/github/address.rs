//! Which `github.com` addresses the reader answers, and what each asks the
//! API for. Anything not listed here keeps the page path.

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

/// What a path segment may carry unencoded in an API path: RFC 3986's
/// unreserved characters. A tag's `/` is encoded, so `releases/tags/a/b`
/// stays one tag.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// A GitHub page the reader answers from the API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Address {
    /// `/{o}/{r}/pull/{n}`, `/pull/{n}/commits`, or `/pull/{n}/files`.
    Pull {
        owner: String,
        repo: String,
        number: u64,
        files: bool,
    },
    /// `/{o}/{r}/issues/{n}`, which may turn out to be a pull request.
    Issue {
        owner: String,
        repo: String,
        number: u64,
    },
    /// A pull request or issue listing, in one repository or across GitHub.
    Search(Search),
    /// `/{o}/{r}/releases`.
    Releases {
        owner: String,
        repo: String,
        page: u32,
    },
    /// `/{o}/{r}/releases/tag/{tag}`, or `/releases/latest` with no tag.
    Release {
        owner: String,
        repo: String,
        tag: Option<String>,
    },
}

/// A listing page as one `search/issues` query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Search {
    /// The repository a `/{o}/{r}/pulls` or `/issues` listing is scoped to.
    pub repo: Option<(String, String)>,
    /// `/pulls` rather than `/issues`.
    pub pulls: bool,
    /// The page's own `q`, decoded, for the addresses the output names.
    pub page_q: Option<String>,
    /// The query sent to the API: the page's `q` with the repository and
    /// type GitHub's page implies, and without its `sort:` qualifier.
    pub query: String,
    /// A `sort:{field}-{dir}` qualifier as the API's `sort` and `order`.
    pub sort: (String, String),
    pub page: u32,
}

impl Address {
    /// The reader's address for `url`, or `None` when the page path should
    /// answer it.
    pub fn parse(url: &str) -> Option<Address> {
        let parsed = url::Url::parse(url).ok()?;
        if !matches!(parsed.scheme(), "https" | "http")
            || !matches!(parsed.host_str()?, "github.com" | "www.github.com")
        {
            return None;
        }
        let mut segments: Vec<&str> = parsed.path_segments()?.collect();
        if segments.last() == Some(&"") {
            segments.pop();
        }
        let param = |key: &str| {
            parsed
                .query_pairs()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.into_owned())
        };
        let page = param("page")
            .and_then(|page| page.parse::<u32>().ok())
            .filter(|page| *page > 0)
            .unwrap_or(1);
        let listing = |repo: Option<(String, String)>, kind: &str| {
            let page_q = param("q").filter(|q| !q.trim().is_empty());
            if repo.is_none() && page_q.is_none() {
                // The site-root listings with no query mean "mine", which
                // needs a sign-in.
                return None;
            }
            let pulls = kind == "pulls";
            let (query, sort) = api_query(repo.as_ref(), pulls, page_q.as_deref())?;
            Some(Address::Search(Search {
                repo,
                pulls,
                page_q,
                query,
                sort,
                page,
            }))
        };
        match segments.as_slice() {
            [kind @ ("pulls" | "issues")] => listing(None, kind),
            [owner, repo, rest @ ..] => {
                let (owner, repo) = (name(owner)?, name(repo)?);
                match rest {
                    ["pull", n] | ["pull", n, "commits"] => Some(Address::Pull {
                        owner,
                        repo,
                        number: number(n)?,
                        files: false,
                    }),
                    ["pull", n, "files"] => Some(Address::Pull {
                        owner,
                        repo,
                        number: number(n)?,
                        files: true,
                    }),
                    ["issues", n] => Some(Address::Issue {
                        owner,
                        repo,
                        number: number(n)?,
                    }),
                    [kind @ ("pulls" | "issues")] => listing(Some((owner, repo)), kind),
                    ["releases"] => Some(Address::Releases { owner, repo, page }),
                    ["releases", "latest"] => Some(Address::Release {
                        owner,
                        repo,
                        tag: None,
                    }),
                    ["releases", "tag", tag @ ..] if !tag.is_empty() => {
                        let tag = tag
                            .iter()
                            .map(|part| percent_decode_str(part).decode_utf8().ok())
                            .collect::<Option<Vec<_>>>()?
                            .join("/");
                        Some(Address::Release {
                            owner,
                            repo,
                            tag: Some(tag),
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

impl Search {
    /// The `search/issues` request for this listing.
    pub fn api_path(&self) -> String {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("q", &self.query)
            .append_pair("sort", &self.sort.0)
            .append_pair("order", &self.sort.1)
            .append_pair("per_page", "100")
            .append_pair("page", &self.page.to_string())
            .finish();
        format!("/search/issues?{query}")
    }

    /// The GitHub page for this listing at `page`.
    pub fn page_url(&self, page: u32) -> String {
        let kind = if self.pulls { "pulls" } else { "issues" };
        let path = match &self.repo {
            Some((owner, repo)) => format!("https://github.com/{owner}/{repo}/{kind}"),
            None => format!("https://github.com/{kind}"),
        };
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        if let Some(q) = &self.page_q {
            query.append_pair("q", q);
        }
        if page > 1 {
            query.append_pair("page", &page.to_string());
        }
        let query = query.finish();
        if query.is_empty() {
            path
        } else {
            format!("{path}?{query}")
        }
    }
}

/// The API query and sort for a listing page's `q`. GitHub's page scopes a
/// repository listing to that repository, adds the type its path names, and
/// shows open items when there is no query; the API does none of that.
///
/// `None` when the query cannot be translated faithfully: an unbalanced
/// quote, or a repository listing whose `q` names another repository (the
/// page keeps its own scope; the API would search the other one).
fn api_query(
    repo: Option<&(String, String)>,
    pulls: bool,
    page_q: Option<&str>,
) -> Option<(String, (String, String))> {
    let mut sort = ("created".to_string(), "desc".to_string());
    let mut terms: Vec<String> = Vec::new();
    for term in split_terms(page_q.unwrap_or("is:open"))? {
        let parsed = term
            .strip_prefix("sort:")
            .filter(|spec| !spec.contains('"'))
            .and_then(|spec| spec.rsplit_once('-'))
            .filter(|(field, dir)| !field.is_empty() && matches!(*dir, "asc" | "desc"))
            .map(|(field, dir)| (field.to_string(), dir.to_string()));
        match parsed {
            Some(parsed) => sort = parsed,
            None => terms.push(term),
        }
    }
    let lower: Vec<String> = terms.iter().map(|t| t.to_ascii_lowercase()).collect();
    let typed = lower.iter().any(|t| {
        matches!(
            t.as_str(),
            "is:pr" | "is:issue" | "type:pr" | "type:issue" | "is:pull-request"
        )
    });
    if !typed {
        terms.push(if pulls { "is:pr" } else { "is:issue" }.to_string());
    }
    if let Some((owner, repo)) = repo {
        let scope = format!("repo:{owner}/{repo}");
        let named: Vec<&String> = lower.iter().filter(|t| t.starts_with("repo:")).collect();
        if named.iter().any(|t| **t != scope.to_ascii_lowercase()) {
            return None;
        }
        if named.is_empty() {
            terms.insert(0, scope);
        }
    }
    Some((terms.join(" "), sort))
}

/// A query's terms, splitting on whitespace outside double quotes, so a
/// quoted phrase stays one term. `None` for an unbalanced quote.
pub(super) fn split_terms(query: &str) -> Option<Vec<String>> {
    let mut terms = Vec::new();
    let mut term = String::new();
    let mut quoted = false;
    for c in query.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                term.push(c);
            }
            c if c.is_whitespace() && !quoted => {
                if !term.is_empty() {
                    terms.push(std::mem::take(&mut term));
                }
            }
            c => term.push(c),
        }
    }
    if quoted {
        return None;
    }
    if !term.is_empty() {
        terms.push(term);
    }
    Some(terms)
}

/// An owner or repository name as GitHub allows it. Anything else is not a
/// repository address, and never reaches an API path.
fn name(segment: &str) -> Option<String> {
    (!segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')))
    .then(|| segment.to_string())
}

fn number(segment: &str) -> Option<u64> {
    segment.parse().ok().filter(|n| *n > 0)
}

/// `segment` encoded for an API path.
pub(super) fn encode_segment(segment: &str) -> String {
    utf8_percent_encode(segment, SEGMENT).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pull(owner: &str, repo: &str, number: u64, files: bool) -> Option<Address> {
        Some(Address::Pull {
            owner: owner.into(),
            repo: repo.into(),
            number,
            files,
        })
    }

    fn search(url: &str) -> Search {
        match Address::parse(url) {
            Some(Address::Search(search)) => search,
            other => panic!("{url}: {other:?}"),
        }
    }

    /// Every recognised shape parses to its variant, and every shape the page
    /// path keeps parses to nothing.
    #[test]
    fn addresses_parse_to_their_shapes_and_others_to_none() {
        let base = "https://github.com/jundot/omlx";
        assert_eq!(
            Address::parse(&format!("{base}/pull/5777")),
            pull("jundot", "omlx", 5777, false)
        );
        assert_eq!(
            Address::parse("https://www.github.com/jundot/omlx/pull/5777/#issuecomment-123456"),
            pull("jundot", "omlx", 5777, false)
        );
        assert_eq!(
            Address::parse(&format!("{base}/pull/5777/commits")),
            pull("jundot", "omlx", 5777, false)
        );
        assert_eq!(
            Address::parse(&format!("{base}/pull/5777/files")),
            pull("jundot", "omlx", 5777, true)
        );
        assert_eq!(
            Address::parse(&format!("{base}/issues/12")),
            Some(Address::Issue {
                owner: "jundot".into(),
                repo: "omlx".into(),
                number: 12
            })
        );
        assert_eq!(
            Address::parse(&format!("{base}/releases?page=2")),
            Some(Address::Releases {
                owner: "jundot".into(),
                repo: "omlx".into(),
                page: 2
            })
        );
        assert_eq!(
            Address::parse(&format!("{base}/releases/latest")),
            Some(Address::Release {
                owner: "jundot".into(),
                repo: "omlx".into(),
                tag: None
            })
        );
        assert_eq!(
            Address::parse("https://github.com/openai/codex/releases/tag/rust-v0.172.0"),
            Some(Address::Release {
                owner: "openai".into(),
                repo: "codex".into(),
                tag: Some("rust-v0.172.0".into())
            })
        );
        // A tag with a slash is one tag, encoded whole for the API.
        let Some(Address::Release { tag: Some(tag), .. }) =
            Address::parse(&format!("{base}/releases/tag/cli/v1%2B2"))
        else {
            panic!("a slashed tag parses");
        };
        assert_eq!(tag, "cli/v1+2");
        assert_eq!(encode_segment(&tag), "cli%2Fv1%2B2");

        // Listing queries: `+` and `%20` are spaces, the repository and the
        // path's type are added, and a sort qualifier becomes parameters.
        let listing = search(&format!("{base}/pulls?q=is:pr+author:bleugreen"));
        assert_eq!(listing.query, "repo:jundot/omlx is:pr author:bleugreen");
        assert_eq!(listing.sort, ("created".into(), "desc".into()));
        assert_eq!(listing.page, 1);
        let listing = search(&format!(
            "{base}/issues?q=label:bug%20sort:updated-asc&page=3"
        ));
        assert_eq!(listing.query, "repo:jundot/omlx label:bug is:issue");
        assert_eq!(listing.sort, ("updated".into(), "asc".into()));
        assert_eq!(listing.page, 3);
        assert!(listing
            .api_path()
            .contains("sort=updated&order=asc&per_page=100&page=3"));
        assert_eq!(
            listing.page_url(4),
            "https://github.com/jundot/omlx/issues?q=label%3Abug+sort%3Aupdated-asc&page=4"
        );
        assert_eq!(
            search(&format!("{base}/pulls")).query,
            "repo:jundot/omlx is:open is:pr"
        );
        // A quoted phrase is one term, sort-like text inside it included.
        let quoted = search(&format!(
            "{base}/issues?q=%22crash+sort:updated-asc%22+is:open"
        ));
        assert_eq!(
            quoted.query,
            "repo:jundot/omlx \"crash sort:updated-asc\" is:open is:issue"
        );
        assert_eq!(quoted.sort, ("created".into(), "desc".into()));
        // The page's own repository named again is not added twice; another
        // repository, or a query that does not tokenize, keeps the page path.
        assert_eq!(
            search(&format!("{base}/pulls?q=repo:jundot/omlx+is:pr")).query,
            "repo:jundot/omlx is:pr"
        );
        assert_eq!(
            Address::parse(&format!("{base}/pulls?q=repo:cli/cli+is:pr")),
            None
        );
        assert_eq!(Address::parse(&format!("{base}/pulls?q=%22unclosed")), None);
        let across = search("https://github.com/pulls?q=is:pr+author:bleugreen");
        assert_eq!(across.repo, None);
        assert_eq!(across.query, "is:pr author:bleugreen");

        for kept in [
            "https://github.com/jundot/omlx/releases/download/v1/omlx.tar.gz",
            "https://github.com/jundot/omlx/blob/main/README.md",
            "https://github.com/jundot/omlx/tree/main/src",
            "https://github.com/jundot/omlx",
            "https://github.com/jundot/omlx/commit/abc1234",
            "https://github.com/jundot/omlx/compare/main...dev",
            "https://github.com/jundot/omlx/pull/5777/checks",
            "https://github.com/jundot/omlx/pull/5777.diff",
            "https://github.com/jundot/omlx/pull/5777.patch",
            "https://github.com/jundot/omlx/pull/abc",
            "https://github.com/pulls",
            "https://github.com/issues?q=",
            "https://gist.github.com/jundot/omlx/pull/1",
            "https://github.example.com/jundot/omlx/pull/1",
            "https://api.github.com/repos/jundot/omlx/pulls/5777",
        ] {
            assert_eq!(Address::parse(kept), None, "{kept}");
        }
    }
}
