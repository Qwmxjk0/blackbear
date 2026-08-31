#!/usr/bin/env bash
# Deterministic OCI-pair policy tests; docker is a subprocess-inherited stub.
set -Eeuo pipefail
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temporary_root="$(mktemp -d)"
trap 'rm -rf -- "$temporary_root"' EXIT
export BLACKBEAR_PROMOTION_TEST_STATE="$temporary_root"
export BLACKBEAR_PROMOTION_TEST_INCOMPLETE=false

docker() {
  [[ "$1 $2" == 'buildx imagetools' ]] || return 89
  local operation="$3" reference component digest
  if [[ "$operation" == inspect ]]; then
    reference="$4"
    component="${reference##*/}"; component="${component%%:*}"
    [[ "$component" == node || "$component" == web ]] || return 89
    if [[ "$reference" == *:candidate ]]; then
      if [[ "${5:-}" == --raw ]]; then
        if [[ "$component" == web && "$BLACKBEAR_PROMOTION_TEST_INCOMPLETE" == true ]]; then
          printf '%s\n' '{"manifests":[{"platform":{"os":"linux","architecture":"amd64"}}]}'
        else
          printf '%s\n' '{"manifests":[{"platform":{"os":"linux","architecture":"amd64"}},{"platform":{"os":"linux","architecture":"arm64"}}]}'
        fi
      else
        if [[ "$component" == node ]]; then printf 'Digest: sha256:%064d\n' 1
        else printf 'Digest: sha256:%064d\n' 2; fi
      fi
    else
      [[ -f "$BLACKBEAR_PROMOTION_TEST_STATE/$component" ]] || return 1
      printf 'Digest: %s\n' "$(< "$BLACKBEAR_PROMOTION_TEST_STATE/$component")"
    fi
  elif [[ "$operation" == create ]]; then
    [[ "$4" == --tag ]] || return 89
    reference="$5"; component="${reference##*/}"; component="${component%%:*}"
    if [[ "$component" == node ]]; then digest="$(printf 'sha256:%064d' 1)"
    elif [[ "$component" == web ]]; then digest="$(printf 'sha256:%064d' 2)"
    else return 89; fi
    # Promotion must use the previously captured digest, never the mutable tag.
    [[ "$6" == "example.invalid/blackbear/$component@$digest" ]] || return 88
    printf '%s\n' "$digest" > "$BLACKBEAR_PROMOTION_TEST_STATE/$component"
    printf '%s\n' "$reference" >> "$BLACKBEAR_PROMOTION_TEST_STATE/writes"
  else
    return 89
  fi
}
export -f docker

promote() {
  bash "$repository_root/scripts/release/promote-image-pair.sh" \
    example.invalid/blackbear/node example.invalid/blackbear/web candidate "$@"
}
write_count() { wc -l < "$temporary_root/writes" | tr -d ' '; }

promote 0.2.0 > "$temporary_root/output"
[[ "$(write_count)" == 2 ]]
promote 0.2.0 >> "$temporary_root/output"
[[ "$(write_count)" == 2 ]]

# A conflicting Web target must be found before an absent Node target is made.
rm "$temporary_root/node"
printf 'sha256:%064d\n' 3 > "$temporary_root/web"
if promote 0.2.0 >> "$temporary_root/output" 2>&1; then
  echo 'Conflicting Web target was accepted.' >&2; exit 1
fi
[[ "$(write_count)" == 2 && ! -e "$temporary_root/node" ]]
grep -Fq 'Refusing to overwrite' "$temporary_root/output"

export BLACKBEAR_PROMOTION_TEST_INCOMPLETE=true
if promote 0.2.0 >> "$temporary_root/output" 2>&1; then
  echo 'Missing architecture was accepted.' >&2; exit 1
fi
[[ "$(write_count)" == 2 && ! -e "$temporary_root/node" ]]
grep -Fq 'does not contain linux/amd64 and linux/arm64' "$temporary_root/output"
export BLACKBEAR_PROMOTION_TEST_INCOMPLETE=false

promote preview --allow-move >> "$temporary_root/output"
[[ "$(write_count)" == 4 ]]
[[ "$(< "$temporary_root/node")" == "$(printf 'sha256:%064d' 1)" ]]
[[ "$(< "$temporary_root/web")" == "$(printf 'sha256:%064d' 2)" ]]
echo 'Image-pair promotion contract passed (5 scenarios; no registry access).'
