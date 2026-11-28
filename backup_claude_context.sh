#!/usr/bin/env bash
# Back up everything a fresh Claude session needs if this one is lost.
#   1. memory files  -> copied into the repo (git carries them)
#   2. transcripts   -> tarred OUTSIDE the repo (too large for git)
# Safe to re-run; it only copies.
set -euo pipefail

REPO="/home/oran4/topaz/topaz-latest"
CLAUDE_DIR="$HOME/.claude/projects/-home-oran4-topaz-topaz-latest"
MEM_DST="$REPO/experimental_phase0/claude_memory"
TAR_DIR="$HOME/claude_context_backups"

mkdir -p "$MEM_DST" "$TAR_DIR"

# 1. memory files into the repo
if [ -d "$CLAUDE_DIR/memory" ]; then
    cp -a "$CLAUDE_DIR/memory/." "$MEM_DST/"
    echo "memory   -> $MEM_DST  ($(ls -1 "$MEM_DST" | wc -l) files)"
else
    echo "memory   -> none found at $CLAUDE_DIR/memory" >&2
fi

# 2. transcripts tarred outside git
STAMP=$(date -u +%Y%m%d-%H%M%S)
TARBALL="$TAR_DIR/transcripts-$STAMP.tar.gz"
if compgen -G "$CLAUDE_DIR"/*.jsonl > /dev/null; then
    # the live session keeps appending to its own .jsonl while we read it;
    # that is a warning, not a failure, so tolerate tar exit 1.
    tar --warning=no-file-changed -czf "$TARBALL" -C "$CLAUDE_DIR" \
        $(cd "$CLAUDE_DIR" && ls *.jsonl) || [ $? -eq 1 ]
    echo "sessions -> $TARBALL  ($(du -h "$TARBALL" | cut -f1))"
else
    echo "sessions -> no .jsonl transcripts found" >&2
fi

# keep the 5 most recent tarballs
ls -1t "$TAR_DIR"/transcripts-*.tar.gz 2>/dev/null | tail -n +6 | xargs -r rm -f

echo
echo "Handover doc: $REPO/experimental_phase0/PROJECT_STATE.md"
echo "Commit it:    cd $REPO && git add CLAUDE.md experimental_phase0/PROJECT_STATE.md experimental_phase0/claude_memory && git commit -m 'update Claude handover context'"
