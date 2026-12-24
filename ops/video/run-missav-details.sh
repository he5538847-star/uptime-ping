#!/bin/bash
# Dedicated tag/description backfill. Shares the regular jobs' lock and limits.
set -euo pipefail
set -a; . /opt/crawl/crawl.env; set +a
# Each batch has its own Beijing-time slot: 02-05 or 05-08.
# Never catch up outside it, even after a manual start or a long lock wait.
hour=$(TZ=Asia/Shanghai date +%H)
case "$hour" in
  02|03|04) end_hour=05 ;;
  05|06|07) end_hour=08 ;;
  *) echo "MissAV detail batch skipped: outside 02:00-08:00 Asia/Shanghai"; exit 0 ;;
esac
day=$(TZ=Asia/Shanghai date +%F)
deadline=$(TZ=Asia/Shanghai date -d "$day $end_hour:00:00" +%s)
remaining=$((deadline - $(date +%s)))
if [ "$remaining" -lt 2700 ]; then
  echo "MissAV detail batch skipped: less than 45 minutes remain in slot"; exit 0
fi
wait_seconds=$((remaining - 2700))
if [ "$wait_seconds" -gt 5400 ]; then wait_seconds=5400; fi
exec 9>/opt/crawl/heavy.lock
if ! flock -w "$wait_seconds" 9; then
  echo "MissAV detail batch skipped: heavy-job lock unavailable in slot"; exit 0
fi
remaining=$((deadline - $(date +%s)))
if [ "$remaining" -lt 2700 ]; then
  echo "MissAV detail batch skipped: slot consumed while waiting"; exit 0
fi
budget_minutes=$((remaining / 60 - 5))
if [ "$budget_minutes" -gt 180 ]; then budget_minutes=180; fi
export GIT_SSH_COMMAND='ssh -i /opt/crawl/deploy_key -o IdentitiesOnly=yes'
if ! timeout 120 flock /opt/crawl/git.lock git -C /opt/crawl/uptime-ping pull -q --ff-only origin main; then
  echo "MissAV detail git pull failed or timed out, continuing with current HEAD" >&2
fi
work=$(mktemp -d /opt/crawl/work/missav-details.XXXXXX)
trap 'rm -rf "$work"' EXIT
git -C /opt/crawl/uptime-ping archive HEAD tools/video | tar -x -C "$work"
export VIDEO_CRAWL_MODE=missav-details VIDEO_MIN_GAP=1.05 DETAIL_CAP=5000
export VIDEO_STREAMS=0 BUDGET_MIN="$budget_minutes" DB_RESERVE_MIN=15 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$work/tools/video"
# Leave 30 seconds for TERM/KILL cleanup before this slot's absolute end.
remaining=$((deadline - $(date +%s) - 30))
if [ "$remaining" -lt 1 ]; then echo "MissAV detail slot expired"; exit 0; fi
timeout --signal=TERM --kill-after=20s "$remaining" /opt/crawl/venv/bin/python "$work/tools/video/video_crawl.py"
