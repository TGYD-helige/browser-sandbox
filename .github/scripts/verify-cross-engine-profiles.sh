#!/usr/bin/env bash
set -euo pipefail
image="${1:-browser-sandbox:local}"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
state_dir="$(mktemp -d)"
mkdir -p "$state_dir/store"
cp "$script_dir/cross-engine-profile-step.mjs" "$state_dir/cross-engine-step.mjs"
chmod 0644 "$state_dir/cross-engine-step.mjs"
container_id=""
extract_id=""
cleanup() {
  local status=$?
  if [[ -n "$container_id" ]]; then
    if ((status != 0)); then
      docker inspect --format 'Runtime state: running={{.State.Running}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}}' "$container_id" || true
      # Upstream errors may include capability URLs; retain only known diagnostic codes.
      docker logs "$container_id" 2>&1 | node --input-type=module -e 'let input=""; for await (const chunk of process.stdin) { input+=chunk; if(input.length>1048576)input=input.slice(-1048576); } console.error([...new Set(input.match(/\bbrowser_[a-z_]+\b|\b(?:ENOSPC|EACCES|ENOENT|EROFS|EPERM|ERR_[A-Z_]+)\b/g) ?? [])].join("\n"));' || true
    fi
    docker rm -f "$container_id" >/dev/null || true
  fi
  if [[ -n "$extract_id" ]]; then docker rm -f "$extract_id" >/dev/null || true; fi
  rm -rf "$state_dir"
  return "$status"
}
trap cleanup EXIT

extract_id="$(docker create "$image")"
docker cp "$extract_id:/opt/browser-sandbox/seccomp.json" "$state_dir/seccomp.json"
docker rm "$extract_id" >/dev/null
extract_id=""

run_phase() {
  local engine="$1"
  local phase="$2"
  local expected_mode="${3:-}"
  local expected_cookies="${4:-}"
  container_id="$(docker run -d -e BROWSER_ENGINE="$engine" --init --cap-drop ALL \
    --sysctl net.ipv4.ip_local_reserved_ports=3001,42000-42999 \
    --cap-add SETUID --cap-add SETGID --cap-add CHOWN --cap-add KILL \
    --cap-add DAC_OVERRIDE --cap-add SYS_CHROOT --cap-add NET_ADMIN \
    --security-opt no-new-privileges --security-opt "seccomp=$state_dir/seccomp.json" \
    --mount "type=bind,src=$state_dir/store,dst=/cross-engine-store" \
    --mount "type=bind,src=$state_dir/cross-engine-step.mjs,dst=/cross-engine-step.mjs,readonly" \
    --shm-size 512m --memory 2g --cpus 2 "$image")"
  for ((attempt=0;attempt<90;attempt++)); do
    if docker exec "$container_id" node /opt/browser-sandbox/dist/healthcheck.js >/dev/null 2>&1; then break; fi
    if ((attempt==89)); then echo "Readiness failed for $engine/$phase" >&2; exit 1; fi
    sleep 1
  done
  docker exec "$container_id" node /cross-engine-step.mjs "$phase" /cross-engine-store
  if [[ -n "$expected_mode" ]]; then
    docker logs "$container_id" 2>&1 | node --input-type=module -e '
      const [expectedMode, expectedCookies] = process.argv.slice(1);
      let input = "";
      for await (const chunk of process.stdin) {
        input += chunk;
        if (input.length > 1048576) input = input.slice(-1048576);
      }
      const found = input.split("\n").some((line) => {
        try {
          const parsed = JSON.parse(line);
          if (parsed.event !== "browser_profile_restored" || parsed.mode !== expectedMode)
            return false;
          if (expectedCookies !== "" && String(parsed.cookiesExtracted) !== expectedCookies)
            return false;
          return true;
        } catch {
          return false;
        }
      });
      if (!found) {
        console.error(`Missing browser_profile_restored log with mode=${expectedMode} cookiesExtracted=${expectedCookies || "any"}`);
        process.exit(1);
      }
    ' "$expected_mode" "$expected_cookies"
  fi
  docker rm -f "$container_id" >/dev/null
  container_id=""
}

run_phase cloakbrowser seed
run_phase chromium upgrade-native migrated false
run_phase chromium upgrade migrated true
run_phase cloakbrowser downgrade cookies_only_fallback true
echo "Cross-engine profile migration (cloakbrowser -> chromium native + journal -> cloakbrowser) passed"
