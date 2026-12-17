#!/bin/bash
# Records the OTLP demo video: a terminal that runs examples/otlp-agent/run.py
# --keep, then Chrome on the trace it prints, on a virtual X display, captured
# with ffmpeg. Needs Xvfb, xterm and ffmpeg (x11grab), a built viewer
# (tracelake-ui/dist) and the viewer's node_modules (for Playwright).
#
#   examples/otlp-agent/record-demo.sh [output.mp4]
#
# Takes about a minute and a half; the video is written to the given file
# (default /tmp/otlp-demo.mp4).
set -euo pipefail
REPO=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-/tmp/otlp-demo.mp4}
WORK=$(mktemp -d /tmp/otlp-demo-rec.XXXXXX)
DISPLAY_NUM=${DEMO_DISPLAY:-:77}
W=1440; H=900
export PATH="$HOME/.cargo/bin:$PATH"

cleanup() {
  [ -n "${FFMPEG_PID:-}" ] && kill -INT "$FFMPEG_PID" 2>/dev/null && wait "$FFMPEG_PID" 2>/dev/null || true
  [ -n "${XVFB_PID:-}" ] && kill "$XVFB_PID" 2>/dev/null || true
  # The server that run.py --keep left running.
  if [ -f "$WORK/run.out" ]; then
    pid=$(grep -o 'kill [0-9]*' "$WORK/run.out" | tail -1 | cut -d' ' -f2 || true)
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT

Xvfb "$DISPLAY_NUM" -screen 0 ${W}x${H}x24 -nolisten tcp > "$WORK/xvfb.log" 2>&1 &
XVFB_PID=$!
sleep 1
ffmpeg -v error -y -f x11grab -video_size ${W}x${H} -framerate 25 -i "$DISPLAY_NUM" -c:v libx264 -preset veryfast -pix_fmt yuv420p "$WORK/raw.mp4" > "$WORK/ffmpeg.log" 2>&1 &
FFMPEG_PID=$!

# The terminal: type the command, run it for real, keep the output.
cat > "$WORK/term.sh" <<EOF
cd "$REPO"
type_out() { local s="\$1"; for ((i=0; i<\${#s}; i++)); do printf '%s' "\${s:i:1}"; sleep 0.035; done; echo; }
printf '\\033[1;36m# TraceLake: a Python agent exports its traces over OTLP/HTTP, then every check runs\\033[0m\\n\\n'
sleep 1.2
printf '\\033[1;32m\$\\033[0m '
type_out "python3 examples/otlp-agent/run.py --keep"
python3 examples/otlp-agent/run.py --keep 2>&1 | tee "$WORK/run.out"
sleep 3
EOF
DISPLAY="$DISPLAY_NUM" xterm -fa 'DejaVu Sans Mono' -fs 13 -geometry 140x40+0+0 -bg '#0f1c2b' -fg '#e8eef5' -e bash "$WORK/term.sh"

LINK=$(grep -o 'http://127.0.0.1:[0-9]*/ui/t/[^ ]*' "$WORK/run.out" | tail -1)
if [ -z "$LINK" ]; then echo "run.py printed no viewer link; see $WORK/run.out" >&2; exit 1; fi
(cd "$REPO/tracelake-ui" && DISPLAY="$DISPLAY_NUM" DEMO_LINK="$LINK" DEMO_WIDTH=$W DEMO_HEIGHT=$H node scripts/record-otlp-demo.mjs)
kill -INT "$FFMPEG_PID"; wait "$FFMPEG_PID" || true; FFMPEG_PID=
ffmpeg -v error -y -i "$WORK/raw.mp4" -c:v libx264 -preset slow -crf 23 -pix_fmt yuv420p -movflags +faststart "$OUT"
echo "video: $OUT ($(ffprobe -v error -show_entries format=duration -of csv=p=0 "$OUT") s); run output: $WORK/run.out"
