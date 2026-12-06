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
hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -o "$2" "$1"; fi; }
cairn_progress_every=10
cairn_verify() {
  case "$2" in
    sha256) echo "$3  $1" | sha256sum -c --quiet - ;;
    blob) [ "$({ printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1)" = "$3" ] ;;
    *) return 1 ;;
  esac
}
cairn_fetch() {
  local rank="$1" id="$2" expected="$3" url="$4" f="$5" kind="$6" pin="$7" pid ticks=0
  if [ -f "$f" ]; then
    cairn_event cached "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
    return 0
  fi
  mkdir -p "$(dirname "$f")"
  if [ "$expected" = - ]; then
    cairn_event fetchBegin "$rank" ",\"file\":\"$id\""
  else
    cairn_event fetchBegin "$rank" ",\"file\":\"$id\",\"expected\":$expected"
  fi
  hf_get "$url" "$f.part" &
  pid=$!
  while kill -0 "$pid" 2>/dev/null; do
    sleep 0.2
    ticks=$((ticks + 1))
    if [ $((ticks % cairn_progress_every)) -eq 0 ] && [ -f "$f.part" ]; then
      cairn_event fetchProgress "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f.part")"
    fi
  done
  if ! wait "$pid"; then
    cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"transfer\""
    rm -f "$f.part"
    exit 1
  fi
  if ! cairn_verify "$f.part" "$kind" "$pin"; then
    echo "$id does not match its pinned $kind" >&2
    cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"checksum\""
    rm -f "$f.part"
    exit 1
  fi
  mv "$f.part" "$f"
  cairn_event fetchEnd "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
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
hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -o "$2" "$1"; fi; }
cairn_progress_every=10
cairn_verify() {
  case "$2" in
    sha256) echo "$3  $1" | sha256sum -c --quiet - ;;
    blob) [ "$({ printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1)" = "$3" ] ;;
    *) return 1 ;;
  esac
}
cairn_fetch() {
  local rank="$1" id="$2" expected="$3" url="$4" f="$5" kind="$6" pin="$7" pid ticks=0
  if [ -f "$f" ]; then
    cairn_event cached "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
    return 0
  fi
  mkdir -p "$(dirname "$f")"
  if [ "$expected" = - ]; then
    cairn_event fetchBegin "$rank" ",\"file\":\"$id\""
  else
    cairn_event fetchBegin "$rank" ",\"file\":\"$id\",\"expected\":$expected"
  fi
  hf_get "$url" "$f.part" &
  pid=$!
  while kill -0 "$pid" 2>/dev/null; do
    sleep 0.2
    ticks=$((ticks + 1))
    if [ $((ticks % cairn_progress_every)) -eq 0 ] && [ -f "$f.part" ]; then
      cairn_event fetchProgress "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f.part")"
    fi
  done
  if ! wait "$pid"; then
    cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"transfer\""
    rm -f "$f.part"
    exit 1
  fi
  if ! cairn_verify "$f.part" "$kind" "$pin"; then
    echo "$id does not match its pinned $kind" >&2
    cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"checksum\""
    rm -f "$f.part"
    exit 1
  fi
  mv "$f.part" "$f"
  cairn_event fetchEnd "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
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
  if curl -fsS -o /dev/null --max-time 5 -H @<(printf 'Authorization: Bearer %s\n' "$CAIRN_INFERENCE_API_KEY") 'http://127.0.0.1:8888/v1/models'; then exit 0; fi
  if [ "$("$rt" inspect -f '{{.State.Running}}' 'cairn-dsv4f-r0' 2>/dev/null)" != true ]; then
    echo "container cairn-dsv4f-r0 exited before it was healthy; its last errors:"
    "$rt" logs --tail 400 'cairn-dsv4f-r0' 2>&1 | grep -E 'Error|error|Exception' | tail -n 6 || "$rt" logs --tail 10 'cairn-dsv4f-r0' 2>&1
    exit 1
  fi
  sleep 5
done
