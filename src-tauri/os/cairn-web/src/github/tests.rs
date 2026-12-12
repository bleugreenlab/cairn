use super::render::{self, Event, Issue, Pull, ReviewComment, SearchResult, Timeline};
use super::*;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn fixture<T: serde::de::DeserializeOwned>(json: &str) -> T {
    serde_json::from_str(json).unwrap()
}

const PULL_5777: &str = include_str!("testdata/pull_5777.json");
const TIMELINE_5777: &str = include_str!("testdata/timeline_5777.json");

fn timeline(events: &str, comments: Option<&str>) -> Timeline {
    Timeline {
        events: fixture(events),
        comments: comments.map(fixture).unwrap_or_default(),
        more: None,
        comments_more: None,
    }
}

/// A pull request reads as its header, its description verbatim and its
/// commits, with none of the page's chrome. The counts are printed for the
/// PR description (`--nocapture`).
#[test]
fn a_pull_request_reads_as_its_description_and_commits() {
    let pull: Pull = fixture(PULL_5777);
    let text = render::pull(&pull, &timeline(TIMELINE_5777, None));
    println!("pull 5777: {} lines", text.lines().count());
    assert!(
        text.starts_with(&format!(
            "# {} (#5777)\n\nURL: https://github.com/jundot/omlx/pull/5777\nFetched: GitHub API (unauthenticated); add ?full for the page\nState: open · Author: bleugreen · main ← bleugreen:",
            pull.title
        )),
        "{text}"
    );
    let body = pull.body.as_deref().unwrap().trim().replace("\r\n", "\n");
    assert!(text.contains(&body), "{text}");
    assert!(text.contains("+595 −136 in 7 files · 15 commits"), "{text}");
    assert!(text.contains("Diff: https://github.com/jundot/omlx/pull/5777.diff"));
    let (_, commits) = text
        .split_once("\n## Commits (15)\n")
        .expect("a commits section");
    assert_eq!(commits.lines().filter(|l| l.starts_with("- ")).count(), 15);
    for chrome in ["Sign in", "Products", "Copilot", "Add this suggestion"] {
        assert!(!text.contains(chrome), "{chrome}: {text}");
    }
    assert!(text.lines().count() <= body.lines().count() + 25);
}

/// Reviews read with their state and their inline comments by file and line;
/// the timeline's bookkeeping (labels, subscriptions, review requests) does
/// not appear.
#[test]
fn a_reviewed_pull_request_carries_reviews_and_inline_comments() {
    let pull: Pull = fixture(include_str!("testdata/pull_15310.json"));
    let events = include_str!("testdata/timeline_15310.json");
    let comments = include_str!("testdata/review_comments_15310.json");
    let text = render::pull(&pull, &timeline(events, Some(comments)));
    println!("pull 15310: {} lines", text.lines().count());
    assert!(text.contains("State: merged"), "{text}");
    assert!(text.contains("\n### "), "{text}");
    assert!(text.contains(" reviewed: "), "{text}");
    let inline: Vec<ReviewComment> = fixture(comments);
    let first = &inline[0];
    let place = format!(
        "`{}:{}`",
        first.path,
        first.line.or(first.original_line).unwrap()
    );
    assert!(text.contains(&place), "{place}: {text}");
    let first_line = first.body.lines().next().unwrap().trim();
    assert!(text.contains(first_line), "{first_line}: {text}");
    // Every inline comment whose review is in the timeline is shown.
    let events: Vec<Event> = fixture(events);
    let reviews: Vec<u64> = events.iter().filter_map(|e| e.id).collect();
    let shown = inline
        .iter()
        .filter(|c| {
            c.pull_request_review_id
                .is_some_and(|id| reviews.contains(&id))
        })
        .count();
    assert_eq!(text.matches("\n- `").count(), shown, "{text}");
    assert!(text.contains("— merged by "), "{text}");
    assert!(text.contains("— force-pushed by "), "{text}");
    assert!(text.contains("— referenced from "), "{text}");
    for dropped in ["labeled", "subscribed", "review_requested", "mentioned"] {
        assert!(!text.contains(dropped), "{dropped}: {text}");
    }
}

/// A listing is a table with one row per hit, telling merged from closed.
#[test]
fn a_listing_reads_as_a_table() {
    let result: SearchResult = fixture(include_str!("testdata/search_bleugreen_omlx.json"));
    let Some(Address::Search(search)) =
        Address::parse("https://github.com/jundot/omlx/pulls?q=is:pr+author:bleugreen")
    else {
        panic!("a listing address");
    };
    let text = render::search(&search, &result);
    println!("search: {} lines", text.lines().count());
    assert!(
        text.contains(
            "Query: `repo:jundot/omlx is:pr author:bleugreen` · 21 results, showing 1–21"
        ),
        "{text}"
    );
    let rows: Vec<&str> = text.lines().filter(|l| l.starts_with("| #")).collect();
    assert_eq!(rows.len(), 21 + 1, "{text}");
    let row = |item: &Issue| {
        rows.iter()
            .find(|r| r.starts_with(&format!("| #{} |", item.number)))
            .copied()
            .unwrap()
    };
    let merged = result
        .items
        .iter()
        .find(|i| {
            i.pull_request
                .as_ref()
                .is_some_and(|p| p.merged_at.is_some())
        })
        .unwrap();
    assert!(row(merged).contains("| merged |"), "{}", row(merged));
    if let Some(open) = result.items.iter().find(|i| i.state == "open" && !i.draft) {
        assert!(row(open).contains("| open |"), "{}", row(open));
    }
    if let Some(closed) = result.items.iter().find(|i| {
        i.state == "closed"
            && i.pull_request
                .as_ref()
                .is_some_and(|p| p.merged_at.is_none())
    }) {
        assert!(row(closed).contains("| closed |"), "{}", row(closed));
    }
    assert!(!text.contains("Next page"), "{text}");
}

/// A release reads as its notes verbatim and its assets, capped.
#[test]
fn a_release_reads_as_its_notes_and_assets() {
    let release: render::Release = fixture(include_str!("testdata/release_tag.json"));
    let text = render::release(&release);
    println!("release: {} lines", text.lines().count());
    assert!(text.contains("Tag: rust-v0.172.0 · "), "{text}");
    let body = release
        .body
        .as_deref()
        .unwrap()
        .trim()
        .replace("\r\n", "\n");
    assert!(text.contains(&body));
    let assets = text.split_once("\n## Assets (").unwrap().1;
    let first = &release.assets[0];
    assert!(assets.contains(&format!("- {} · ", first.name)), "{assets}");
    let listed = assets.lines().filter(|l| l.starts_with("- ")).count();
    assert_eq!(
        listed,
        release.assets.len().min(40) + usize::from(release.assets.len() > 40)
    );

    let list: Vec<render::ReleaseSummary> = fixture(include_str!("testdata/releases.json"));
    let text = render::releases("openai", "codex", 1, &list, true);
    assert_eq!(text.lines().filter(|l| l.starts_with("| ")).count(), 31);
    assert!(text.contains("Older releases: https://github.com/openai/codex/releases?page=2"));
}

/// One canned answer: status, extra headers, body.
struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

fn ok(body: impl Into<String>) -> Answer {
    Answer {
        status: 200,
        headers: Vec::new(),
        body: body.into(),
    }
}

/// A listener that answers one connection per canned answer, in order, and
/// returns each request's head.
async fn serve(
    answers: impl FnOnce(&str) -> Vec<Answer>,
) -> (String, tokio::task::JoinHandle<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let answers = answers(&base);
    let server = tokio::spawn(async move {
        let mut heads = Vec::new();
        for answer in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 4096];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                head.extend_from_slice(&buf[..n]);
            }
            heads.push(String::from_utf8_lossy(&head).into_owned());
            let mut response = format!(
                "HTTP/1.1 {} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                answer.status,
                answer.body.len()
            );
            for (name, value) in &answer.headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            response.push_str(&answer.body);
            socket.write_all(response.as_bytes()).await.unwrap();
        }
        heads
    });
    (base, server)
}

fn request_path(head: &str) -> &str {
    head.split_whitespace().nth(1).unwrap()
}

fn pull_address() -> Address {
    Address::parse("https://github.com/jundot/omlx/pull/5777").unwrap()
}

/// A pull request read asks for the pull request and its timeline, follows
/// the timeline's next page, and never sends a credential.
#[tokio::test]
async fn a_pull_request_read_follows_the_timeline_pages_without_a_credential() {
    let events: Vec<serde_json::Value> = fixture(TIMELINE_5777);
    let (first, second) = events.split_at(8);
    let (first, second) = (
        serde_json::to_string(first).unwrap(),
        serde_json::to_string(second).unwrap(),
    );
    let (base, server) = serve(|base| {
        let next = format!("{base}/repositories/1/issues/5777/timeline?per_page=100&page=2");
        vec![
            ok(PULL_5777),
            Answer {
                status: 200,
                headers: vec![(
                    "Link".into(),
                    format!("<{next}>; rel=\"next\", <{next}>; rel=\"last\""),
                )],
                body: first,
            },
            ok(second),
        ]
    })
    .await;
    let text = read(&pull_address(), &base).await.unwrap();
    let heads = server.await.unwrap();
    let paths: Vec<&str> = heads.iter().map(|h| request_path(h)).collect();
    assert_eq!(
        paths,
        [
            "/repos/jundot/omlx/pulls/5777",
            "/repos/jundot/omlx/issues/5777/timeline?per_page=100",
            "/repositories/1/issues/5777/timeline?per_page=100&page=2",
        ]
    );
    assert!(text.contains("\n## Commits (15)\n"), "{text}");
    for head in &heads {
        let head = head.to_ascii_lowercase();
        assert!(!head.contains("\r\nauthorization:"), "{head}");
        assert!(head.contains("\r\nuser-agent: cairn/"), "{head}");
    }
}

/// A private or missing repository is a failure naming the address and the
/// `gh` command a run request can use; a spent budget is a fallback naming
/// when it resets.
#[tokio::test]
async fn not_found_and_rate_limited_answers_say_what_to_do() {
    let (base, server) = serve(|_| {
        vec![Answer {
            status: 404,
            headers: Vec::new(),
            body: include_str!("testdata/not_found.json").into(),
        }]
    })
    .await;
    let Err(Failure::NotFound(guidance)) = read(&pull_address(), &base).await else {
        panic!("a 404 is NotFound");
    };
    server.await.unwrap();
    assert!(guidance.starts_with("GitHub answered 404 to an unauthenticated read of jundot/omlx#5777: the repository is private, or this pull request does not exist."), "{guidance}");
    assert!(
        guidance.contains("`gh pr view 5777 -R jundot/omlx --comments`"),
        "{guidance}"
    );

    let limited: serde_json::Value = fixture(include_str!("testdata/rate_limited.json"));
    let (base, server) = serve(|_| {
        vec![Answer {
            status: 403,
            headers: limited["headers"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                .collect(),
            body: limited["body"].to_string(),
        }]
    })
    .await;
    let Err(Failure::Unavailable(line)) = read(&pull_address(), &base).await else {
        panic!("a spent budget is Unavailable");
    };
    server.await.unwrap();
    let reset = chrono::DateTime::from_timestamp(1_797_076_800, 0)
        .unwrap()
        .with_timezone(&chrono::Local)
        .format("%H:%M");
    assert_eq!(
        line,
        format!("GitHub's unauthenticated API limit is spent until {reset} (local); this is the page as scraped.")
    );

    let (base, server) = serve(|_| {
        vec![Answer {
            status: 502,
            headers: Vec::new(),
            body: "{}".into(),
        }]
    })
    .await;
    let Err(Failure::Unavailable(line)) = read(&pull_address(), &base).await else {
        panic!("a server error is Unavailable");
    };
    server.await.unwrap();
    assert_eq!(
        line,
        "GitHub's API could not answer (HTTP 502); this is the page as scraped."
    );
}

/// The suggested command is run in the operator's shell, so a tag or query
/// from the URL reaches it as literal words, never as syntax or a flag.
#[test]
fn private_repository_guidance_quotes_what_came_from_the_url() {
    let tag =
        Address::parse("https://github.com/o/r/releases/tag/v1%27%3Bcurl%20x%7Csh%3B%27").unwrap();
    let guidance = not_found(&tag, 404);
    assert!(
        guidance.contains(r#"`gh release view -R o/r -- 'v1'\'';curl x|sh;'\'''`"#),
        "{guidance}"
    );
    let flag = Address::parse("https://github.com/o/r/releases/tag/--repo=evil/x").unwrap();
    assert!(
        not_found(&flag, 404).contains("`gh release view -R o/r -- --repo=evil/x`"),
        "{}",
        not_found(&flag, 404)
    );
    let search =
        Address::parse("https://github.com/o/r/issues?q=%22a+$(id)%22+-label:wontfix+author:me")
            .unwrap();
    let guidance = not_found(&search, 422);
    assert!(
        guidance.contains(r#"`gh search issues -- repo:o/r '"a $(id)"' -label:wontfix author:me`"#),
        "{guidance}"
    );
    assert_eq!(shell_word(""), "''");
}

/// A search 422 is private-repository guidance only when GitHub says the
/// repository cannot be searched; any other 422 falls back to the page.
#[tokio::test]
async fn only_a_visibility_422_ends_a_search_read() {
    let address = Address::parse("https://github.com/jundot/omlx/pulls?q=is:pr&page=11").unwrap();
    let answer = |body: &str| Answer {
        status: 422,
        headers: Vec::new(),
        body: body.into(),
    };
    let window = r#"{"message":"Validation Failed","errors":[{"message":"Only the first 1000 search results are available","code":"invalid"}]}"#;
    let (base, server) = serve(|_| vec![answer(window)]).await;
    let result = read(&address, &base).await;
    server.await.unwrap();
    assert_eq!(
        result,
        Err(Failure::Unavailable(
            "GitHub's API refused the request (HTTP 422: Validation Failed: Only the first 1000 \
             search results are available); this is the page as scraped."
                .into()
        ))
    );
    let hidden = r#"{"message":"Validation Failed","errors":[{"message":"The listed users and repositories cannot be searched either because the resources do not exist or you do not have permission to view them.","code":"invalid"}]}"#;
    let (base, server) = serve(|_| vec![answer(hidden)]).await;
    let result = read(&address, &base).await;
    server.await.unwrap();
    assert!(
        matches!(&result, Err(Failure::NotFound(g)) if g.contains("`gh search prs -- repo:jundot/omlx`")),
        "{result:?}"
    );
}

/// Inline review comments cut by the page cap say so and name where they
/// continue, separately from the timeline.
#[tokio::test]
async fn capped_inline_comments_name_their_continuation() {
    let comments: Vec<serde_json::Value> =
        fixture(include_str!("testdata/review_comments_15310.json"));
    let thirds: Vec<String> = comments
        .chunks(comments.len().div_ceil(3))
        .map(|chunk| serde_json::to_string(chunk).unwrap())
        .collect();
    let (base, server) = serve(|base| {
        let next = |page: u32| Answer {
            status: 200,
            headers: vec![(
                "Link".into(),
                format!("<{base}/repositories/1/pulls/15310/comments?per_page=100&page={page}>; rel=\"next\""),
            )],
            body: thirds[page as usize - 2].clone(),
        };
        vec![
            ok(include_str!("testdata/pull_15310.json")),
            ok(include_str!("testdata/timeline_15310.json")),
            next(2),
            next(3),
            next(4),
        ]
    })
    .await;
    let address = Address::parse("https://github.com/cli/cli/pull/15310").unwrap();
    let text = read(&address, &base).await.unwrap();
    server.await.unwrap();
    assert!(
        text.contains(&format!(
            "\nInline review comments are cut at their first {}; they continue at \
             {base}/repos/cli/cli/pulls/15310/comments?per_page=100&page=4\n",
            comments.len()
        )),
        "{text}"
    );
    assert!(!text.contains("The timeline is cut"), "{text}");
}
