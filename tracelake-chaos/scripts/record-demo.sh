#!/bin/bash
# Records the chaos demo video: a terminal that runs a small chaos batch for
# real (random kill -9 runs, one run at each crash point, two-compactor
# checks, an orphan check) and then shows, from the last full report
# (chaos/report.md), the summary and the seeds of bugs that were found and
# fixed, on a virtual X display captured with
# ffmpeg. Needs Xvfb, xterm and ffmpeg (x11grab), and a built tracelake-chaos
# (run the command below once first, so the video does not show a build).
#
#   tracelake-chaos/scripts/record-demo.sh [output.mp4]
#
# Takes about a minute; the video is written to the given file (default
# /tmp/chaos-demo.mp4). The batch writes its own report to chaos/demo, so the
# full report in chaos/ is left alone.
set -euo pipefail
REPO=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-/tmp/chaos-demo.mp4}
WORK=$(mktemp -d /tmp/chaos-demo-rec.XXXXXX)
DISPLAY_NUM=${DEMO_DISPLAY:-:78}
W=1600; H=900
export PATH="$HOME/.cargo/bin:$PATH"
DEMO_ARGS=${DEMO_ARGS:---only random,failpoints,compactors,orphans --runs 8 --failpoint-runs 1 --compactor-runs 3 --orphan-runs 1 --seed 7}

cleanup() {
  [ -n "${FFMPEG_PID:-}" ] && kill -INT "$FFMPEG_PID" 2>/dev/null && wait "$FFMPEG_PID" 2>/dev/null || true
  [ -n "${XVFB_PID:-}" ] && kill "$XVFB_PID" 2>/dev/null || true
}
trap cleanup EXIT

Xvfb "$DISPLAY_NUM" -screen 0 ${W}x${H}x24 -nolisten tcp > "$WORK/xvfb.log" 2>&1 &
XVFB_PID=$!
sleep 1
ffmpeg -v error -y -f x11grab -video_size ${W}x${H} -framerate 25 -i "$DISPLAY_NUM" -c:v libx264 -preset veryfast -pix_fmt yuv420p "$WORK/raw.mp4" > "$WORK/ffmpeg.log" 2>&1 &
FFMPEG_PID=$!

# The terminal: type each command, run it for real.
cat > "$WORK/term.sh" <<EOF
cd "$REPO"
type_out() { local s="\$1"; for ((i=0; i<\${#s}; i++)); do printf '%s' "\${s:i:1}"; sleep 0.02; done; echo; }
note() { printf '\\033[1;36m# %s\\033[0m\\n' "\$1"; }
prompt() { printf '\\033[1;32m\$\\033[0m '; }
note "TraceLake chaos tests: a real server is fed spans (JSON and OTLP), compacted, deleted from,"
note "killed with kill -9 at random moments and at four crash points, restarted, and checked:"
note "nothing acknowledged may be lost, changed or doubled; nothing deleted may come back."
echo
sleep 2
prompt
type_out "cargo run -q -p tracelake-chaos -- $DEMO_ARGS --out chaos/demo"
cargo run -q -p tracelake-chaos -- $DEMO_ARGS --out chaos/demo 2>&1 | tee "$WORK/run.out"
sleep 2
if [ -f chaos/report.md ]; then
  clear
  note "The full acceptance run: 1000 random kill -9 runs, 50 at each crash point, two compactors, orphans"
  echo
  prompt
  type_out "sed -n '3,24p' chaos/report.md"
  sed -n '3,24p' chaos/report.md
  sleep 6
  echo
  note "Bugs the runs found on the way: each seed failed before its fix and is run again first, every time"
  echo
  prompt
  type_out "grep -A 13 '^## Seeds that failed before' chaos/report.md | cut -c1-175"
  grep -A 13 '^## Seeds that failed before' chaos/report.md | cut -c1-175
  sleep 7
fi
EOF
DISPLAY="$DISPLAY_NUM" LC_ALL=C.UTF-8 xterm -u8 -fa 'DejaVu Sans Mono' -fs 11 -geometry 180x50+0+0 -bg '#0f1c2b' -fg '#e8eef5' -e bash "$WORK/term.sh"

kill -INT "$FFMPEG_PID"; wait "$FFMPEG_PID" || true; FFMPEG_PID=
ffmpeg -v error -y -i "$WORK/raw.mp4" -c:v libx264 -preset slow -crf 23 -pix_fmt yuv420p -movflags +faststart "$OUT"
echo "video: $OUT ($(ffprobe -v error -show_entries format=duration -of csv=p=0 "$OUT") s); batch output: $WORK/run.out"
