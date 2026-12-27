#!/usr/bin/env bash
set -euo pipefail

# Verify the repository never accesses vendor credentials or undocumented account APIs.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

PATTERNS=(
  'auth\.json'
  '\.credentials\.json'
  'oauth_creds\.json'
  '/api/oauth/'
  'backend-api/wham'
  'cloudcode-pa'
  'CLAUDE_CODE_OAUTH_TOKEN'
  'ANTHROPIC_[A-Z0-9_]+'
  'OPENAI_[A-Z0-9_]+'
  'SecItemCopyMatching'
  'SecKeychainFind'
  'security-framework'
  'secret-service'
  '\bkeyring\b'
  'CredRead[AW]?'
)

# Reviewed exceptions: one pattern in one file each. Everywhere else the pattern stays forbidden.
allowed_files() {
  case "$1" in
    'auth\.json')
      # Only the modification time of Codex's login file, to notice an account switch; never its contents.
      echo 'crates/hub-adapters/src/codex.rs'
      echo 'crates/hub-adapters/tests/codex_listing.rs' ;;
    'ANTHROPIC_[A-Z0-9_]+')
      # A fake CLI and a made-up value in a test.
      echo 'crates/hub-adapters/tests/claude_sign_in.rs' ;;
  esac
}

FAILED=0
for pat in "${PATTERNS[@]}"; do
  EXCLUDE=(':!tools/check-no-credentials.sh')
  while IFS= read -r file; do
    [ -n "$file" ] && EXCLUDE+=(":!$file")
  done < <(allowed_files "$pat")
  if git grep -n -E "$pat" -- crates/ app/ dsh-plugin/ tools/ "${EXCLUDE[@]}" 2>/dev/null; then
    echo "ERROR: forbidden credential pattern matched: $pat" >&2
    FAILED=1
  fi
done

if [ "$FAILED" -ne 0 ]; then
  exit 1
fi
echo "check-no-credentials: PASS"
