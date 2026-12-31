# NSE Historical Equity Candle Downloader

Standalone, resumable Angel One SmartAPI downloader that fetches **NSE cash equity (`-EQ`)** intraday OHLCV candle data only (no futures, options, indices, commodities, or currencies).

Downloads in priority order: **`15m` → `5m` → `1m` → `3m` → `10m`**.

## Setup (no venv — GCP VM / Linux)
```bash
cd nse-history-downloader
pip3 install --user --break-system-packages -r requirements.txt
cp .env.example .env && chmod 600 .env
```
*(Or on Debian/Ubuntu, install system packages `sudo apt-get install -y python3-requests python3-dotenv python3-cryptography python3-pyotp` instead of `pip3`.)*

Fill in `.env` (or pass `--env-file ~/intradaystocks/.env` to reuse an existing `.env` without copying credentials). Never commit `.env` or `data/`.

## Background run (survives SSH disconnect)
Since a detached background process cannot prompt for TOTP, pick one:
- Set `ANGEL_TOTP_SECRET` in `.env` (recommended for overnight runs), **or**
- Set `SESSION_CACHE_KEY` in `.env` and run once interactively: `python3 download_history.py --env-file ~/intradaystocks/.env --login-only`

Then launch detached in the background:
```bash
chmod +x run_bg.sh
bash run_bg.sh --env-file ~/intradaystocks/.env --priority-file ~/intradaystocks/watchlist.txt --intervals 15m,5m,1m
```
Monitor or stop cleanly anytime:
```bash
tail -f data/downloader.log
kill "$(cat data/downloader.pid)"   # saves checkpoint cleanly; re-run run_bg.sh to resume
```

## Usage

### 1. Preview plan & ETA (no login, no API calls)
```bash
python3 download_history.py --dry-run
```

### 2. Quick smoke test (5 stocks, 10 days)
```bash
python3 download_history.py --symbols RELIANCE,INFY,TCS,HDFCBANK,ICICIBANK --days 10
```

### 3. Full NSE `-EQ` download (priority order, resumable)
```bash
python3 download_history.py --priority-file ../intradaystocks/watchlist.txt
```
- Downloads `15m` for all stocks first, then `5m`, then `1m`, then `3m`, then `10m`.
- `--priority-file` downloads liquid watchlist stocks first inside each timeframe.
- Press `Ctrl+C` anytime; re-running the exact same command resumes from `data/checkpoint.sqlite` and retries failed chunks.

### 4. Custom timeframes / lookback
```bash
# Priority 3 timeframes only, last 120 days
python3 download_history.py --intervals 15m,5m,1m --days 120
```

## Defaults & SmartAPI Chunk Limits
| Timeframe | SmartAPI interval | Chunk size | Default lookback |
|---|---|---|---|
| `15m` | `FIFTEEN_MINUTE` | 180 days | 180 days (1 req/stock) |
| `5m` | `FIVE_MINUTE` | 90 days | 180 days (2 req/stock) |
| `1m` | `ONE_MINUTE` | 28 days | 60 days (3 req/stock) |
| `3m` | `THREE_MINUTE` | 55 days | 60 days (2 req/stock) |
| `10m` | `TEN_MINUTE` | 90 days | 90 days (1 req/stock) |

**Rate-limit note:** Angel One returns **plain-text HTTP `403`** (`exceeding access rate`) when `getCandleData` is called too fast. The script starts at `--min-gap 2.2`, adapts upward on `403`/`429` hits, applies a shared cooldown, and retries with jittered backoff.
At `2.2s/req`, ~2,867 stocks × 9 chunks ≈ **15–16 hours** for all 5 timeframes (or ~**10.5 hours** for `--intervals 15m,5m,1m` first).

**Important:** Do **not** run this simultaneously with your live `intradaystocks` instance on the same Angel One client code — they share the historical API rate limit and session token.

## Output Format
```text
data/
  checkpoint.sqlite
  scrip_master_YYYY-MM-DD.json
  candles/
    15m/RELIANCE.csv.gz
    5m/RELIANCE.csv.gz
    1m/RELIANCE.csv.gz
    3m/RELIANCE.csv.gz
    10m/RELIANCE.csv.gz
```
Columns: `timestamp,open,high,low,close,volume` (ISO-8601 IST timestamps, sorted ascending, deduplicated).

Load directly in Python:
```python
import pandas as pd
df = pd.read_csv("data/candles/5m/RELIANCE.csv.gz", parse_dates=["timestamp"])
```
