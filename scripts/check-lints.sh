#!/usr/bin/env bash
#
# check-lints.sh — lint-suppression governance gate for the AgentSpaces workspace.
#
# `cargo clippy -- -D warnings` cannot reject an UNJUSTIFIED lint suppression: a
# crate-level `#![allow(...)]` removes the warning outright, so `-D warnings` has
# nothing left to deny. This gate closes that hole so a green build can never be
# bought by silencing a finding instead of fixing it:
#
#   1. A crate-level blanket `#![allow(...)]` is FORBIDDEN anywhere under crates/
#      or ui/ — always a violation.
#   2. An item-level `#[allow(...)]` is permitted ONLY with an adjacent
#      `// allow: <reason>` justification comment, either trailing the attribute
#      or on the line directly above it.
#
# Exit status: 0 = clean, 1 = one or more violations (fail-closed on any error).
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"

# Directories that ship committed Rust source the policy governs.
search_dirs=()
for dir in crates ui; do
  if [[ -d "${repo_root}/${dir}" ]]; then
    search_dirs+=("${repo_root}/${dir}")
  fi
done

# On a fresh checkout the crates/ or ui/ trees may not exist yet — treat as a clean pass.
if [[ ${#search_dirs[@]} -eq 0 ]]; then
  echo "check-lints: no crates/ or ui/ tree present yet — nothing to scan."
  exit 0
fi

# Collect Rust sources NUL-delimited so paths with spaces stay intact.
rs_files=()
while IFS= read -r -d '' file; do
  rs_files+=("${file}")
done < <(find "${search_dirs[@]}" -type f -name '*.rs' -print0)

if [[ ${#rs_files[@]} -eq 0 ]]; then
  echo "check-lints: no Rust sources under crates/ or ui/ yet — nothing to scan."
  exit 0
fi

# awk scans each file with one line of look-behind for the justification comment.
# The patterns are WHITESPACE-TOLERANT: Rust accepts interior spaces/tabs between
# the attribute tokens (`# ! [ allow ( ... ) ]`), so a naive `#![allow(` literal
# match could be evaded by simply re-spacing the attribute. The inner
# (crate-level) pattern requires a `!` after `#`; the outer (item-level) pattern
# has none, so the item-level branch never matches a crate-level line regardless
# of spacing.
if awk '
    FNR == 1 { prev = "" }
    {
      if ($0 ~ /#[ \t]*![ \t]*\[[ \t]*allow[ \t]*\(/) {
        printf "%s:%d: forbidden crate-level #![allow(...)] — fix the finding, do not silence it\n", FILENAME, FNR > "/dev/stderr"
        violations = 1
      } else if ($0 ~ /#[ \t]*\[[ \t]*allow[ \t]*\(/) {
        if ($0 !~ /\/\/[ \t]*allow:/ && prev !~ /\/\/[ \t]*allow:/) {
          printf "%s:%d: #[allow(...)] without an adjacent `// allow: <reason>` justification\n", FILENAME, FNR > "/dev/stderr"
          violations = 1
        }
      }
      prev = $0
    }
    END { exit violations + 0 }
  ' "${rs_files[@]}"
then
  echo "check-lints: OK — no blanket crate-level allows; every #[allow(...)] is justified."
  exit 0
fi

echo "check-lints: FAILED — unjustified lint suppression(s) listed above." >&2
exit 1
