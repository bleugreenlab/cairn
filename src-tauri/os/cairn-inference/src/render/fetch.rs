use std::fmt::Write as _;

use super::placement::quote;
use crate::control::Refusal;
use crate::profile::{InferenceProfile, WeightFile};

pub(super) const CACHE_MARK: &str = "\u{1}hf\u{1}";

pub fn cache_dir(repo: &str) -> String {
    format!("hub/models--{}", repo.replace('/', "--"))
}

pub(super) fn cached_snapshot(cache: &str, repo: &str, revision: &str) -> String {
    format!(
        "{}/{}/snapshots/{revision}",
        cache.trim_end_matches('/'),
        cache_dir(repo)
    )
}

fn cached_path(cache: &str, repo: &str, revision: &str, path: &str) -> String {
    format!("{}/{path}", cached_snapshot(cache, repo, revision))
}

pub fn cached_weight_path(cache: &str, weight: &WeightFile) -> String {
    cached_path(cache, &weight.repo, &weight.revision, &weight.path)
}

// WHY: `curl -L` drops a custom `Authorization` header on a redirect to another host, so
// the token never reaches the CDN the hub redirects to.
const HF_GET: &str = r#"hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -C - -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -C - -o "$2" "$1"; fi; }"#;

// WHY: mirrors cairn-common's `inference_start_events::START_EVENT_MARKER`, which this facet
// cannot depend on; a test holds the two equal.
pub(super) const EVENT_MARKER: &str = "cairn-inference-event/1 ";

pub(super) fn events_prelude(out: &mut String) {
    let _ = write!(
        out,
        r#"cairn_event() {{ printf '{EVENT_MARKER}{{"event":"%s","rank":%s%s}}\n' "$1" "$2" "${{3:-}}" >&2; }}
cairn_begin() {{ cairn_event prepareBegin "$1" ",\"step\":\"$2\""; }}
cairn_end() {{ cairn_event prepareEnd "$1" ",\"step\":\"$2\",\"cached\":$3"; }}
cairn_size() {{ stat -c %s "$1" 2>/dev/null || stat -f %z "$1" 2>/dev/null || echo 0; }}
"#
    );
}

const CAIRN_VERIFY: &str = r#"cairn_progress_every=10
cairn_verify() {
  case "$2" in
    sha256) echo "$3  $1" | sha256sum -c --quiet - ;;
    blob) [ "$({ printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1)" = "$3" ] ;;
    *) return 1 ;;
  esac
}
cairn_learn() {
  if [ -n "${CAIRN_LOCAL_LEARNED:-}" ]; then
    printf '%s %s %s %s %s\n' "$1" "$2" "$(cairn_size "$3")" "$(cairn_mtime "$3")" "$3" >>"$CAIRN_LOCAL_LEARNED" || true
  fi
}"#;

const CAIRN_LOCAL: &str = r#"cairn_mtime() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || echo 0; }
cairn_hash() {
  case "$2" in
    sha256) sha256sum "$1" | cut -d ' ' -f 1 ;;
    blob) { printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1 ;;
  esac
}
cairn_place() {
  rm -f "$2"
  if [ "$(uname)" = Darwin ]; then
    if cp -c "$1" "$2" 2>/dev/null; then echo clone; return 0; fi
  elif cp --reflink=always "$1" "$2" 2>/dev/null; then
    echo clone; return 0
  fi
  rm -f "$2"
  if ln "$1" "$2" 2>/dev/null; then echo link; return 0; fi
  if cp "$1" "$2" 2>/dev/null; then echo copy; return 0; fi
  rm -f "$2"
  return 1
}
cairn_local() {
  local rank="$1" id="$2" expected="$3" f="$4" kind="$5" pin="$6"
  local column=3 lines size mtime sha blob hint src known hash how
  if [ "$expected" = - ] || [ -z "${CAIRN_LOCAL_SOURCES:-}" ] || [ ! -r "$CAIRN_LOCAL_SOURCES" ]; then
    return 1
  fi
  if [ "$kind" = blob ]; then column=4; fi
  lines="$(awk -v s="$expected" -v k="$column" -v p="$pin" '$1 == s && ($k == "-" || $k == p) { print (($k == p) ? 0 : (($5 == p) ? 1 : 2)) " " $0 }' "$CAIRN_LOCAL_SOURCES" | sort -s -n -k 1,1 | cut -d ' ' -f 2-)"
  if [ -z "$lines" ]; then
    return 1
  fi
  cairn_event localBegin "$rank" ",\"file\":\"$id\""
  while read -r size mtime sha blob hint src <&4; do
    if [ ! -f "$src" ] || [ ! -r "$src" ] || [ "$(cairn_size "$src")" != "$size" ] || [ "$(cairn_mtime "$src")" != "$mtime" ]; then
      continue
    fi
    if [ "$kind" = sha256 ]; then known="$sha"; else known="$blob"; fi
    if [ "$known" != "$pin" ]; then
      hash="$(cairn_hash "$src" "$kind" || true)"
      if [ -n "$hash" ] && [ -n "${CAIRN_LOCAL_LEARNED:-}" ]; then
        printf '%s %s %s %s %s\n' "$kind" "$hash" "$size" "$mtime" "$src" >>"$CAIRN_LOCAL_LEARNED" || true
      fi
      if [ "$hash" != "$pin" ]; then
        continue
      fi
    fi
    if ! how="$(cairn_place "$src" "$f.local")"; then
      continue
    fi
    if [ "$(cairn_size "$src")" != "$size" ] || [ "$(cairn_mtime "$src")" != "$mtime" ] || [ "$(cairn_size "$f.local")" != "$size" ]; then
      rm -f "$f.local"
      continue
    fi
    mv "$f.local" "$f"
    echo "$id: reused $src ($how), no transfer" >&2
    cairn_event found "$rank" ",\"file\":\"$id\",\"bytes\":$size,\"from\":\"$src\""
    return 0
  done 4<<<"$lines"
  return 1
}
if [ -n "${CAIRN_LOCAL_SOURCES:-}" ] && [ -r "$CAIRN_LOCAL_SOURCES" ]; then
  sed -n 's/^# //p' "$CAIRN_LOCAL_SOURCES" >&2
fi"#;

const CAIRN_FETCH: &str = r#"cairn_watch() {
  local rank="$1" id="$2" f="$3" pid="$4" ticks=0
  while kill -0 "$pid" 2>/dev/null; do
    sleep 0.2
    ticks=$((ticks + 1))
    if [ $((ticks % cairn_progress_every)) -eq 0 ] && [ -f "$f.part" ]; then
      cairn_event fetchProgress "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f.part")"
    fi
  done
  wait "$pid"
}
cairn_fresh_part() {
  if [ "$2" = - ]; then
    rm -f "$1.part"
  elif [ -f "$1.part" ] && [ "$(cairn_size "$1.part")" -ge "$2" ]; then
    rm -f "$1.part"
  fi
}
cairn_peer_get() {
  local url="$1" pin="$2" token="$3" out="$4"
  set -- -fsS --connect-timeout 5 --speed-limit 5000000 --speed-time 20 -C - -o "$out" -w '%{http_code}'
  if [ "$pin" != - ]; then
    set -- "$@" -k --pinnedpubkey "sha256//$pin"
  fi
  if [ "$token" != - ]; then
    curl "$@" -H @<(printf 'Authorization: Bearer %s\n' "$token") "$url"
  else
    curl "$@" "$url"
  fi
}
cairn_fetch() {
  local rank="$1" id="$2" expected="$3" url="$4" f="$5" kind="$6" pin="$7"
  local tagged=0 sources="" first=hf by="" rc code codes reason retried s label purl ppin ptoken
  if [ -f "$f" ]; then
    cairn_event cached "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
    return 0
  fi
  mkdir -p "$(dirname "$f")"
  if [ "$rank" = 0 ] && cairn_local "$rank" "$id" "$expected" "$f" "$kind" "$pin"; then
    return 0
  fi
  if [ "$rank" = 0 ] && [ -n "${CAIRN_BLOB_SOURCES:-}" ] && [ -r "$CAIRN_BLOB_SOURCES" ]; then
    tagged=1
    if [ "$kind" = sha256 ]; then
      sources="$(grep -F "$pin " "$CAIRN_BLOB_SOURCES" || true)"
    fi
    if [ -n "$sources" ]; then
      first="$(printf '%s\n' "$sources" | head -n 1 | cut -d ' ' -f 2)"
    fi
  fi
  local more=""
  if [ "$expected" != - ]; then
    more=",\"expected\":$expected"
  fi
  if [ "$tagged" = 1 ]; then
    more="$more,\"source\":\"$first\""
  fi
  cairn_event fetchBegin "$rank" ",\"file\":\"$id\"$more"
  if [ -n "$sources" ]; then
    while read -r s label purl ppin ptoken <&3; do
      [ "$s" = "$pin" ] || continue
      retried=0
      while :; do
        cairn_fresh_part "$f" "$expected"
        codes="$(mktemp "${TMPDIR:-/tmp}/cairn-fetch.XXXXXX")"
        cairn_peer_get "$purl" "$ppin" "$ptoken" "$f.part" >"$codes" &
        if cairn_watch "$rank" "$id" "$f" $!; then rc=0; else rc=$?; fi
        code="$(cat "$codes" 2>/dev/null || true)"
        rm -f "$codes"
        if [ "$rc" != 0 ] && [ "$code" = 416 ] && [ "$retried" = 0 ]; then
          rm -f "$f.part"
          retried=1
          continue
        fi
        break
      done
      ptoken=""
      if [ "$rc" = 0 ]; then
        if cairn_verify "$f.part" "$kind" "$pin"; then
          by="$label"
          break
        fi
        reason=checksum
        rm -f "$f.part"
      elif [ "$code" = 503 ]; then
        reason=busy
      elif [ "$rc" = 6 ] || [ "$rc" = 7 ] || { [ "$rc" = 28 ] && [ "$code" = 000 ]; }; then
        reason=unreachable
      else
        reason=transfer
      fi
      cairn_event fetchFallback "$rank" ",\"file\":\"$id\",\"from\":\"$label\",\"reason\":\"$reason\""
    done 3<<<"$sources"
  fi
  if [ -z "$by" ]; then
    retried=0
    while :; do
      cairn_fresh_part "$f" "$expected"
      local resumed=0
      if [ -s "$f.part" ]; then resumed=1; fi
      hf_get "$url" "$f.part" &
      if ! cairn_watch "$rank" "$id" "$f" $!; then
        cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"transfer\""
        rm -f "$f.part"
        exit 1
      fi
      if cairn_verify "$f.part" "$kind" "$pin"; then
        break
      fi
      rm -f "$f.part"
      if [ "$resumed" = 1 ] && [ "$retried" = 0 ]; then
        retried=1
        continue
      fi
      echo "$id does not match its pinned $kind" >&2
      cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"checksum\""
      exit 1
    done
    by=hf
  fi
  mv "$f.part" "$f"
  cairn_learn "$kind" "$pin" "$f"
  more=""
  if [ "$tagged" = 1 ]; then
    more=",\"source\":\"$by\""
  fi
  cairn_event fetchEnd "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")$more"
}
"#;

pub(super) fn cache_prelude(out: &mut String) {
    out.push_str("hf=\"${HF_HOME:-$HOME/.cache/huggingface}\"\n");
    out.push_str(HF_GET);
    out.push('\n');
    out.push_str(CAIRN_VERIFY);
    out.push('\n');
    out.push_str(CAIRN_LOCAL);
    out.push('\n');
    out.push_str(CAIRN_FETCH);
}

#[cfg(any(test, feature = "test-utils"))]
pub fn fetch_helpers() -> String {
    let mut out = String::new();
    events_prelude(&mut out);
    cache_prelude(&mut out);
    out
}

fn file_id(
    profile: &InferenceProfile,
    repo: &str,
    revision: &str,
    path: &str,
) -> Result<String, Refusal> {
    // WHY: the shell prints this id unescaped inside a JSON string; the location checks
    // already keep every real name JSON-safe.
    let id = format!("{repo}@{revision}/{path}");
    if id
        .chars()
        .any(|c| !c.is_ascii_graphic() || matches!(c, '"' | '\\' | '\''))
    {
        return Err(Refusal(format!(
            "profile {} pins {id:?}, whose name a start could not report",
            profile.id
        )));
    }
    Ok(id)
}

pub(super) fn fetch_plan(out: &mut String, profile: &InferenceProfile, rank: usize) {
    let sizes: Vec<Option<u64>> = profile
        .model
        .pinned_config_files()
        .map(|file| file.size)
        .chain(profile.model.pinned_weights().map(|weight| weight.size))
        .collect();
    let bytes = sizes
        .iter()
        .copied()
        .sum::<Option<u64>>()
        .map_or(String::new(), |bytes| format!(",\"bytes\":{bytes}"));
    let line = format!(
        "{EVENT_MARKER}{{\"event\":\"fetchPlan\",\"rank\":{rank},\"files\":{}{bytes}}}",
        sizes.len()
    );
    let _ = writeln!(out, "printf '%s\\n' {} >&2", quote(&line));
}

pub(super) fn fetch_pinned(
    out: &mut String,
    profile: &InferenceProfile,
    rank: usize,
) -> Result<(), Refusal> {
    let mut fetch = |repo: &str,
                     revision: &str,
                     path: &str,
                     size: Option<u64>,
                     kind: &str,
                     pin: &str|
     -> Result<(), Refusal> {
        let url = format!("https://huggingface.co/{repo}/resolve/{revision}/{path}");
        let _ = writeln!(
            out,
            "cairn_fetch {rank} {} {} {} \"$hf\"/{} {kind} {}",
            quote(&file_id(profile, repo, revision, path)?),
            size.map_or("-".to_string(), |size| size.to_string()),
            quote(&url),
            quote(cached_path("", repo, revision, path).trim_start_matches('/')),
            quote(pin),
        );
        Ok(())
    };
    for file in profile.model.pinned_config_files() {
        let (kind, pin) = match (&file.sha256, &file.git_blob) {
            (Some(sha256), _) => ("sha256", sha256),
            (None, Some(blob)) => ("blob", blob),
            (None, None) => unreachable!("checked by ConfigFile::problem"),
        };
        fetch(&file.repo, &file.revision, &file.path, file.size, kind, pin)?;
    }
    for weight in profile.model.pinned_weights() {
        fetch(
            &weight.repo,
            &weight.revision,
            &weight.path,
            weight.size,
            "sha256",
            &weight.sha256,
        )?;
    }
    for repo in profile.model.repos() {
        let _ = writeln!(out, "mkdir -p \"$hf\"/{}", quote(&cache_dir(repo)));
    }
    Ok(())
}
