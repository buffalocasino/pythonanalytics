#!/usr/bin/env bash
set -e

# ----- config -----
WORKERS=50               # concurrent browser pages
RATE=20                  # requests / second
TOP_N=10000              # how many domains
OUT_DIR="$HOME/tracker_census"
# ------------------

sudo apt-get update -qq
sudo apt-get install -y python3.11-venv python3-pip git unzip tmux

mkdir -p "$OUT_DIR" && cd "$OUT_DIR"
python3 -m venv venv && source venv/bin/activate

pip install -U pip wheel
pip install aiohttp aiolimiter tldextract sqlalchemy beautifulsoup4 lxml playwright

playwright install chromium

# --- pull crawler (single file) ---
curl -fsSL -o tracker_scanner.py \
  https://raw.githubusercontent.com/<your-user>/<your-repo>/main/tracker_scanner.py

# --- Tranco top-N ---
curl -fsSL "https://tranco-list.eu/download/3G6L/$TOP_N" -o domains.csv

# --- small tuning for headless VM ---
sed -i 's/^WORKERS =.*/WORKERS = '$WORKERS'/'  tracker_scanner.py
sed -i 's/^RATE =.*/RATE = '$RATE'/'            tracker_scanner.py

# --- run inside tmux ---
tmux new-session -d -s crawl \
  "source venv/bin/activate && python tracker_scanner.py 2>&1 | tee crawl.log"
echo "Crawl started in tmux session 'crawl'."
echo "Attach:  tmux attach -t crawl"
echo "DB will be: $OUT_DIR/tracker_census.db"