#!/usr/bin/env bash
# Rendered by Cairn from profile deepseek-v4-flash-vision-exp-dspark-x2 for deployment dsv4f.
set -euo pipefail
: "${CAIRN_INFERENCE_API_KEY:?this start was given no API key; the executor that ran it is older than the runner}"
printf '%s\n' 'cairn-inference-event/1 {"event":"fetchPlan","rank":0,"files":3,"bytes":1085165498}' >&2
printf '%s\n' 'cairn-inference-event/1 {"event":"fetchPlan","rank":1,"files":3,"bytes":1085165498}' >&2
# rank 1 on bginf-sp2
ssh -o BatchMode=yes '10.20.20.41' 'bash -ls' <<'CAIRN_RANK_1'
set -euo pipefail
if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi
cairn_event() { printf 'cairn-inference-event/1 {"event":"%s","rank":%s%s}\n' "$1" "$2" "${3:-}" >&2; }
cairn_begin() { cairn_event prepareBegin "$1" ",\"step\":\"$2\""; }
cairn_end() { cairn_event prepareEnd "$1" ",\"step\":\"$2\",\"cached\":$3"; }
cairn_size() { stat -c %s "$1" 2>/dev/null || stat -f %z "$1" 2>/dev/null || echo 0; }
hf="${HF_HOME:-$HOME/.cache/huggingface}"
hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -C - -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -C - -o "$2" "$1"; fi; }
cairn_progress_every=10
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
}
cairn_mtime() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || echo 0; }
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
fi
cairn_watch() {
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
src="${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources/f3d76450f3d76450f3d76450f3d76450f3d76450"
cairn_begin 1 source
if [ ! -d "$src/.git" ]; then rm -rf "$src.part"; mkdir -p "$src.part"; git -C "$src.part" init -q; git -C "$src.part" fetch -q --depth 1 'https://github.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark' 'f3d76450f3d76450f3d76450f3d76450f3d76450'; git -C "$src.part" checkout -q FETCH_HEAD; mv "$src.part" "$src"; cairn_end 1 source false; else cairn_end 1 source true; fi
cairn_fetch 1 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' 727 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' blob '8b4b87fc69023e7a224eb6563753aaf3223d8b98'
cairn_fetch 1 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' 11422947 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' sha256 'a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8'
cairn_fetch 1 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' 1073741824 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' sha256 '0000000000000000000000000000000000000000000000000000000000000000'
mkdir -p "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp'
cairn_begin 1 image
if "$rt" image inspect 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8' >/dev/null 2>&1; then cairn_end 1 image true; else "$rt" pull 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8'; cairn_end 1 image false; fi
"$rt" rm -f 'cairn-dsv4f-r1' >/dev/null 2>&1 || true
if [ "$rt" = docker ]; then gpu=(--gpus all); else gpu=(--device nvidia.com/gpu=all); fi
if [ "$rt" = podman ]; then extra=(--security-opt label=disable --group-add keep-groups); else extra=(); fi
cairn_event engineStart 1
"$rt" run -d --restart no --name 'cairn-dsv4f-r1' --ipc host --network host --shm-size '64gb' "${gpu[@]}" --ulimit 'memlock=-1:-1' "${extra[@]}" -v "$src"/'patches':'/opt/patches:ro' -v "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp':'/root/.cache/huggingface/hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp:ro' -e 'HEADLESS=1' -e 'NCCL_CUMEM_ENABLE=0' -e 'VLLM_HOST_IP=10.0.1.2' -e 'HF_HUB_OFFLINE=1' --entrypoint '' 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8' 'bash' '-c' '/opt/patches/apply.sh && exec vllm serve deepseek-ai/DeepSeek-V4-Flash-Vision-Exp --revision 6821d6ad3681a4b137b066b76094fa82ebd0a380 --served-model-name deepseek-ai/DeepSeek-V4-Flash-Vision-Exp --port 8888 --tensor-parallel-size 2 --nnodes 2 --node-rank 1 --master-addr 10.0.1.1 --speculative-config '\''{"method":"dspark","num_speculative_tokens":5}'\'''
CAIRN_RANK_1
# rank 0 on bginf-sp1
set -euo pipefail
if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi
cairn_event() { printf 'cairn-inference-event/1 {"event":"%s","rank":%s%s}\n' "$1" "$2" "${3:-}" >&2; }
cairn_begin() { cairn_event prepareBegin "$1" ",\"step\":\"$2\""; }
cairn_end() { cairn_event prepareEnd "$1" ",\"step\":\"$2\",\"cached\":$3"; }
cairn_size() { stat -c %s "$1" 2>/dev/null || stat -f %z "$1" 2>/dev/null || echo 0; }
hf="${HF_HOME:-$HOME/.cache/huggingface}"
hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -C - -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -C - -o "$2" "$1"; fi; }
cairn_progress_every=10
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
}
cairn_mtime() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || echo 0; }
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
fi
cairn_watch() {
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
src="${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources/f3d76450f3d76450f3d76450f3d76450f3d76450"
cairn_begin 0 source
if [ ! -d "$src/.git" ]; then rm -rf "$src.part"; mkdir -p "$src.part"; git -C "$src.part" init -q; git -C "$src.part" fetch -q --depth 1 'https://github.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark' 'f3d76450f3d76450f3d76450f3d76450f3d76450'; git -C "$src.part" checkout -q FETCH_HEAD; mv "$src.part" "$src"; cairn_end 0 source false; else cairn_end 0 source true; fi
cairn_fetch 0 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' 727 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' blob '8b4b87fc69023e7a224eb6563753aaf3223d8b98'
cairn_fetch 0 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' 11422947 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/tokenizer.json' sha256 'a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8'
cairn_fetch 0 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' 1073741824 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors' sha256 '0000000000000000000000000000000000000000000000000000000000000000'
mkdir -p "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp'
cairn_begin 0 image
if "$rt" image inspect 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8' >/dev/null 2>&1; then cairn_end 0 image true; else "$rt" pull 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8'; cairn_end 0 image false; fi
"$rt" rm -f 'cairn-dsv4f-r0' >/dev/null 2>&1 || true
if [ "$rt" = docker ]; then gpu=(--gpus all); else gpu=(--device nvidia.com/gpu=all); fi
if [ "$rt" = podman ]; then extra=(--security-opt label=disable --group-add keep-groups); else extra=(); fi
cairn_event engineStart 0
VLLM_API_KEY="$CAIRN_INFERENCE_API_KEY" "$rt" run -d --restart no --name 'cairn-dsv4f-r0' --ipc host --network host --shm-size '64gb' "${gpu[@]}" --ulimit 'memlock=-1:-1' "${extra[@]}" -v "$src"/'patches':'/opt/patches:ro' -v "$hf"/'hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp':'/root/.cache/huggingface/hub/models--deepseek-ai--DeepSeek-V4-Flash-Vision-Exp:ro' -e 'NCCL_CUMEM_ENABLE=0' -e 'VLLM_HOST_IP=10.0.1.1' -e VLLM_API_KEY -e 'HF_HUB_OFFLINE=1' --entrypoint '' 'ghcr.io/anemll/dspark-vllm-gx10@sha256:a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8' 'bash' '-c' '/opt/patches/apply.sh && exec vllm serve deepseek-ai/DeepSeek-V4-Flash-Vision-Exp --revision 6821d6ad3681a4b137b066b76094fa82ebd0a380 --served-model-name deepseek-ai/DeepSeek-V4-Flash-Vision-Exp --port 8888 --tensor-parallel-size 2 --nnodes 2 --node-rank 0 --master-addr 10.0.1.1 --speculative-config '\''{"method":"dspark","num_speculative_tokens":5}'\'''
while true; do
  if curl -fsS -o /dev/null --max-time 5 -H @<(printf 'Authorization: Bearer %s\n' "$CAIRN_INFERENCE_API_KEY") 'http://10.20.20.40:8888/v1/models'; then exit 0; fi
  if [ "$("$rt" inspect -f '{{.State.Running}}' 'cairn-dsv4f-r0' 2>/dev/null)" != true ]; then
    echo "container cairn-dsv4f-r0 exited before it was healthy; its last errors:"
    "$rt" logs --tail 400 'cairn-dsv4f-r0' 2>&1 | grep -E 'Error|error|Exception' | tail -n 6 || "$rt" logs --tail 10 'cairn-dsv4f-r0' 2>&1
    exit 1
  fi
  sleep 5
done
