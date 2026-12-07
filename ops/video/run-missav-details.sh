#!/bin/bash
# Dedicated tag/description backfill. Shares the regular jobs' lock and limits.
set -euo pipefail
set -a; . /opt/crawl/crawl.env; set +a
exec 9>/opt/crawl/heavy.lock
flock -w 21600 9
export GIT_SSH_COMMAND='ssh -i /opt/crawl/deploy_key -o IdentitiesOnly=yes'
git -C /opt/crawl/uptime-ping pull --ff-only
work=$(mktemp -d /opt/crawl/work/missav-details.XXXXXX)
trap 'rm -rf "$work"' EXIT
git -C /opt/crawl/uptime-ping archive HEAD tools/video | tar -x -C "$work"
export VIDEO_CRAWL_MODE=missav-details VIDEO_MIN_GAP=1.05 DETAIL_CAP=5000
export VIDEO_STREAMS=0 BUDGET_MIN=180 DB_RESERVE_MIN=15 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$work/tools/video"
/opt/crawl/venv/bin/python "$work/tools/video/video_crawl.py"
