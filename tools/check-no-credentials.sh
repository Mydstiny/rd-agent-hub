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

FAILED=0
for pat in "${PATTERNS[@]}"; do
  if git grep -n -E "$pat" -- crates/ app/ dsh-plugin/ tools/ ':!tools/check-no-credentials.sh' 2>/dev/null; then
    echo "ERROR: forbidden credential pattern matched: $pat" >&2
    FAILED=1
  fi
done

if [ "$FAILED" -ne 0 ]; then
  exit 1
fi
echo "check-no-credentials: PASS"
