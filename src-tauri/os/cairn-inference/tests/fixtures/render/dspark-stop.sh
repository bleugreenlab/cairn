#!/usr/bin/env bash
# Rendered by Cairn for deployment dsv4f: remove every rank's container.
set -uo pipefail
if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi
source_root="${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources/coordinated"
source_refs="$source_root/.refs"
source_locked=0
cairn_lock_sources() {
  [[ -d "$source_root" && ! -L "$source_root" && ! -L "$source_root/.retention.lock" ]] || return 1
  exec 9>>"$source_root/.retention.lock" || return 1
  flock -x 9 || return 1
  source_locked=1
}
cairn_remove_source_refs() {
  [[ "$(uname -s)" == Linux && -d "$source_root" && ! -L "$source_root" && -d "$source_refs" && ! -L "$source_refs" ]] || return 0
  local dir ref id inspected removed
  for dir in "$source_refs"/*; do
    [[ -d "$dir" && ! -L "$dir" && "${dir##*/}" =~ ^[0-9a-f]{40}$ ]] || continue
    for ref in "$dir/$rt-"*; do
      [[ -f "$ref" && ! -L "$ref" ]] || continue
      id="${ref##*/}"
      id="${id#"$rt-"}"
      [[ "$id" =~ ^[0-9a-f]{64}$ ]] || continue
      cmp -s -- "$ref" <(printf '%s\n' "$name") || continue
      inspected=$("$rt" container inspect --format '{{.Id}}' -- "$id" 2>/dev/null) || continue
      [[ "$inspected" == "$id" ]] || continue
      removed=$("$rt" rm -f -- "$id" 2>/dev/null) || continue
      [[ "$removed" == "$id" ]] || continue
      rm -- "$ref" || return 1
    done
  done
}
cairn_resolve_source_bind() {
  if [[ "$source_locked" != 1 ]]; then
    printf '%s\n' "$1"
    return
  fi
  local resolved
  resolved=$(realpath -m -- "$1") || return 1
  case "$resolved" in
    *:*) printf 'invalid source bind path: %s\n' "$resolved" >&2; return 1 ;;
    "$source_checkout"|"$source_checkout"/*) printf '%s\n' "$resolved" ;;
    *) printf 'source bind escapes checkout: %s\n' "$1" >&2; return 1 ;;
  esac
}
cairn_unlock_sources() {
  if [[ "$source_locked" == 1 ]]; then
    exec 9>&-
    source_locked=0
  fi
}
name='cairn-dsv4f-r0'
cairn_remove_source_refs || true
"$rt" rm -f "$name" >/dev/null 2>&1 || true
ssh -o BatchMode=yes '10.20.20.41' 'bash -lc '\''if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi
source_root="${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources/coordinated"
source_refs="$source_root/.refs"
source_locked=0
cairn_lock_sources() {
  [[ -d "$source_root" && ! -L "$source_root" && ! -L "$source_root/.retention.lock" ]] || return 1
  exec 9>>"$source_root/.retention.lock" || return 1
  flock -x 9 || return 1
  source_locked=1
}
cairn_remove_source_refs() {
  [[ "$(uname -s)" == Linux && -d "$source_root" && ! -L "$source_root" && -d "$source_refs" && ! -L "$source_refs" ]] || return 0
  local dir ref id inspected removed
  for dir in "$source_refs"/*; do
    [[ -d "$dir" && ! -L "$dir" && "${dir##*/}" =~ ^[0-9a-f]{40}$ ]] || continue
    for ref in "$dir/$rt-"*; do
      [[ -f "$ref" && ! -L "$ref" ]] || continue
      id="${ref##*/}"
      id="${id#"$rt-"}"
      [[ "$id" =~ ^[0-9a-f]{64}$ ]] || continue
      cmp -s -- "$ref" <(printf '\''\'\'''\''%s\n'\''\'\'''\'' "$name") || continue
      inspected=$("$rt" container inspect --format '\''\'\'''\''{{.Id}}'\''\'\'''\'' -- "$id" 2>/dev/null) || continue
      [[ "$inspected" == "$id" ]] || continue
      removed=$("$rt" rm -f -- "$id" 2>/dev/null) || continue
      [[ "$removed" == "$id" ]] || continue
      rm -- "$ref" || return 1
    done
  done
}
cairn_resolve_source_bind() {
  if [[ "$source_locked" != 1 ]]; then
    printf '\''\'\'''\''%s\n'\''\'\'''\'' "$1"
    return
  fi
  local resolved
  resolved=$(realpath -m -- "$1") || return 1
  case "$resolved" in
    *:*) printf '\''\'\'''\''invalid source bind path: %s\n'\''\'\'''\'' "$resolved" >&2; return 1 ;;
    "$source_checkout"|"$source_checkout"/*) printf '\''\'\'''\''%s\n'\''\'\'''\'' "$resolved" ;;
    *) printf '\''\'\'''\''source bind escapes checkout: %s\n'\''\'\'''\'' "$1" >&2; return 1 ;;
  esac
}
cairn_unlock_sources() {
  if [[ "$source_locked" == 1 ]]; then
    exec 9>&-
    source_locked=0
  fi
}
name='\''\'\'''\''cairn-dsv4f-r1'\''\'\'''\''
cairn_remove_source_refs || true
"$rt" rm -f "$name" >/dev/null 2>&1 || true
'\''' || echo 'could not reach bginf-sp2 to remove rank 1'
exit 0
