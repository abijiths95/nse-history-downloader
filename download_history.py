#!/usr/bin/env python3
"""Resumable Angel One SmartAPI historical candle downloader for NSE cash equities (-EQ only).

Downloads OHLCV candles strictly for intraday NSE equity stocks (no futures, options, or indices)
in priority order: 15m -> 5m -> 1m -> 3m -> 10m.

Stores compressed CSV files under <out>/candles/<tf>/<SYMBOL>.csv.gz and tracks completed chunks
in <out>/checkpoint.sqlite so runs can be stopped with Ctrl+C and safely resumed.
"""
from __future__ import annotations

import argparse
import csv
import getpass
import gzip
import json
import logging
import os
import random
import re
import signal
import sqlite3
import sys
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv

IST = ZoneInfo("Asia/Kolkata")
ROOT = "https://apiconnect.angelone.in"
SCRIP_MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
MAX_SCRIP_MASTER_BYTES = 100 * 1024 * 1024
_TOTP_RE = re.compile(r"^\d{6}$")
_SYM_RE = re.compile(r"^[A-Z0-9&_-]{1,30}$")

# Priority order: 15m, 5m, 1m first, then 3m, 10m.
DEFAULT_PRIORITY_INTERVALS = ("15m", "5m", "1m", "3m", "10m")

# Angel One SmartAPI interval metadata: (api_name, safe_chunk_days, default_total_days).
# Chunk sizes stay slightly below SmartAPI's documented per-request caps (200/100/30/60/100d).
INTERVAL_SPECS: dict[str, tuple[str, int, int]] = {
    "15m": ("FIFTEEN_MINUTE", 180, 180),
    "5m": ("FIVE_MINUTE", 90, 180),
    "1m": ("ONE_MINUTE", 28, 60),
    "3m": ("THREE_MINUTE", 55, 60),
    "10m": ("TEN_MINUTE", 90, 90),
}

log = logging.getLogger("nse_history")
_stop_requested = False


def _handle_stop(signum, _frame):
    global _stop_requested
    _stop_requested = True
    log.warning("Stop signal (%s) received; finishing current request and saving checkpoint...", signum)


class BrokerError(Exception):
    pass


class AngelHistoryClient:
    """Minimal Angel One SmartAPI HTTPS client with encrypted daily session caching and 403 backoff."""

    def __init__(self, api_key: str, client_code: str, pin: str, totp_secret: str,
                 session_cache_key: str, data_dir: Path, min_gap: float = 1.5, retries: int = 4,
                 require_creds: bool = True):
        if require_creds and not (api_key and client_code and pin):
            raise BrokerError("Missing ANGEL_API_KEY, ANGEL_CLIENT_CODE, or ANGEL_PIN in environment / .env")
        self._api_key = api_key
        self._client_code = client_code
        self._pin = pin
        self._totp_secret = totp_secret
        self._session_cache_key = session_cache_key
        self._data_dir = data_dir
        self._min_gap = max(0.5, float(min_gap))
        self._gap = self._min_gap
        self._ok_streak = 0
        self._retries = max(1, int(retries))

        self.jwt: Optional[str] = None
        self.refresh_token: Optional[str] = None
        self.session = requests.Session()
        self._last_call = 0.0
        self._rate_limit_until = 0.0

        mac = ":".join(f"{(uuid.getnode() >> s) & 0xFF:02x}" for s in range(40, -8, -8))
        self.headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-UserType": "USER",
            "X-SourceID": "WEB",
            "X-ClientLocalIP": "127.0.0.1",
            "X-ClientPublicIP": "127.0.0.1",
            "X-MACAddress": mac,
            "X-PrivateKey": self._api_key,
        }

    def now(self) -> datetime:
        return datetime.now(IST)

    def _fernet(self):
        if not self._session_cache_key:
            return None
        try:
            from cryptography.fernet import Fernet
            return Fernet(self._session_cache_key.encode("utf-8"))
        except Exception:
            log.warning("Invalid SESSION_CACHE_KEY; session cache disabled (in-memory only)")
            return None

    def _session_cache_path(self) -> Path:
        return self._data_dir / "angel_session.enc"

    def _load_session_cache(self) -> bool:
        path = self._session_cache_path()
        if not path.exists():
            return False
        f = self._fernet()
        if not f:
            return False
        try:
            payload = json.loads(f.decrypt(path.read_bytes()).decode("utf-8"))
            if not isinstance(payload, dict) or payload.get("date") != str(self.now().date()):
                path.unlink(missing_ok=True)
                return False
            jwt = payload.get("jwt")
            if not jwt:
                path.unlink(missing_ok=True)
                return False
            self.jwt = jwt
            self.refresh_token = payload.get("refresh_token")
            log.info("Loaded encrypted Angel One session cache for %s", payload["date"])
            return True
        except Exception:
            log.warning("Invalid encrypted session cache; removing it")
            path.unlink(missing_ok=True)
            return False

    def _save_session_cache(self) -> None:
        f = self._fernet()
        if not f:
            return
        path = self._session_cache_path()
        tmp = path.with_suffix(".enc.tmp")
        payload = {
            "date": str(self.now().date()),
            "jwt": self.jwt,
            "refresh_token": self.refresh_token,
        }
        try:
            token = f.encrypt(json.dumps(payload).encode("utf-8"))
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as fp:
                fp.write(token)
            os.replace(tmp, path)
        except OSError as e:
            log.warning("Could not write encrypted session cache: %s", type(e).__name__)

    def _refresh_session(self) -> bool:
        if not self.refresh_token:
            return False
        try:
            r = self.session.post(
                ROOT + "/rest/auth/angelbroking/jwt/v1/generateTokens",
                data=json.dumps({"refreshToken": self.refresh_token}),
                headers=dict(self.headers),
                timeout=15,
            )
            data = r.json()
            if data.get("status") and isinstance(data.get("data"), dict) and data["data"].get("jwtToken"):
                self.jwt = data["data"]["jwtToken"]
                if data["data"].get("refreshToken"):
                    self.refresh_token = data["data"]["refreshToken"]
                self._save_session_cache()
                log.info("Refreshed Angel One session token")
                return True
        except (requests.RequestException, ValueError) as e:
            log.warning("Session refresh failed: %s", type(e).__name__)
        return False

    def _throttle(self) -> None:
        wait = max(self._last_call + self._gap, self._rate_limit_until) - time.time()
        if wait > 0:
            time.sleep(wait)

    def _on_rate_limit(self, throttle: bool) -> float:
        self._ok_streak = 0
        if throttle:
            self._gap = min(6.0, self._gap + 0.3)
        self._rate_limit_until = max(self._rate_limit_until, time.time() + 4.0)
        return self._gap

    def _post(self, path: str, body: dict, auth: bool = True, throttle: bool = True) -> dict:
        headers = dict(self.headers)
        if auth:
            headers["Authorization"] = f"Bearer {self.jwt}"
        if throttle:
            self._throttle()
        try:
            for attempt in range(self._retries):
                if _stop_requested and auth:
                    raise BrokerError("Interrupted by stop signal")
                try:
                    r = self.session.post(ROOT + path, data=json.dumps(body), headers=headers, timeout=20)
                except requests.RequestException as e:
                    backoff = 2.5 * (attempt + 1) + random.uniform(0.1, 0.5)
                    log.warning("Network error on %s (%s); retry %d/%d", path, type(e).__name__, attempt + 1, self._retries)
                    time.sleep(backoff)
                    continue

                try:
                    data = r.json()
                except ValueError:
                    raw = (r.text or "").strip().lower()
                    # Angel One returns plain-text HTTP 403 ("exceeding access rate") instead of 429 JSON.
                    if r.status_code in (403, 429) and "access rate" in raw:
                        gap = self._on_rate_limit(throttle)
                        backoff = 3.0 * (attempt + 1) + random.uniform(0.2, 0.8)
                        log.warning("Rate limited on %s (HTTP %s); gap=%.1fs retry %d/%d", path, r.status_code, gap, attempt + 1, self._retries)
                        time.sleep(backoff)
                        continue
                    log.warning("Non-JSON response on %s (HTTP %s)", path, r.status_code)
                    return {"status": False, "message": "Unexpected broker response", "errorcode": str(r.status_code)}

                code = str(data.get("errorcode") or data.get("errorCode") or "")
                msg = str(data.get("message") or "")
                msg_l = msg.lower()
                if r.status_code == 429 or code == "AB1021" or "access rate" in msg_l:
                    gap = self._on_rate_limit(throttle)
                    backoff = 3.0 * (attempt + 1) + random.uniform(0.2, 0.8)
                    log.warning("Rate limited on %s (%s); gap=%.1fs retry %d/%d", path, code or r.status_code, gap, attempt + 1, self._retries)
                    time.sleep(backoff)
                    continue

                is_auth_err = (
                    r.status_code == 401
                    or code in ("AG8001", "AG8002", "AG8003", "AB1010", "AB8050", "AB8051")
                    or any(k in msg_l for k in ("invalid token", "token expired", "session expired", "unauthorized", "jwt"))
                )
                if auth and is_auth_err:
                    log.info("Session expired (%s); attempting refresh/login", code or r.status_code)
                    if self._refresh_session():
                        headers["Authorization"] = f"Bearer {self.jwt}"
                        continue
                    self.login(allow_cache=False)
                    headers["Authorization"] = f"Bearer {self.jwt}"
                    continue

                if throttle:
                    self._ok_streak += 1
                    if self._ok_streak >= 10 and self._gap > self._min_gap:
                        self._gap = max(self._min_gap, self._gap - 0.1)
                        self._ok_streak = 0
                return data
        finally:
            if throttle:
                self._last_call = time.time()
        raise BrokerError(f"{path} failed after {self._retries} attempts")

    def login(self, allow_cache: bool = True) -> None:
        if allow_cache and self._load_session_cache():
            return
        if self._totp_secret:
            import pyotp
            totp = pyotp.TOTP(self._totp_secret).now()
        else:
            if not sys.stdin.isatty():
                raise BrokerError("Set ANGEL_TOTP_SECRET in .env or run interactively to enter the 6-digit TOTP")
            totp = getpass.getpass("Enter 6-digit Angel One TOTP: ").strip()
        if not _TOTP_RE.fullmatch(totp):
            raise BrokerError("TOTP code must be exactly 6 digits")
        data = self._post(
            "/rest/auth/angelbroking/user/v1/loginByPassword",
            {"clientcode": self._client_code, "password": self._pin, "totp": totp},
            auth=False,
            throttle=False,
        )
        if not data.get("status") or not isinstance(data.get("data"), dict) or not data["data"].get("jwtToken"):
            raise BrokerError(f"Angel One login failed ({data.get('errorcode') or 'unknown'})")
        self.jwt = data["data"]["jwtToken"]
        self.refresh_token = data["data"].get("refreshToken")
        self._save_session_cache()
        log.info("Logged in to Angel One SmartAPI")

    def load_nse_equities(self) -> dict[str, str]:
        """Download/cache OpenAPIScripMaster.json and return strictly NSE -EQ equity symbols -> token."""
        cache = self._data_dir / f"scrip_master_{self.now().date()}.json"
        master = None
        if cache.exists():
            try:
                loaded = json.loads(cache.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    master = loaded
            except (OSError, ValueError):
                log.warning("Invalid scrip master cache %s; re-downloading", cache.name)

        if master is None:
            log.info("Downloading NSE instrument list...")
            try:
                r = requests.get(SCRIP_MASTER_URL, timeout=60, stream=True)
                r.raise_for_status()
                buf = bytearray()
                for chunk in r.iter_content(chunk_size=65536):
                    if not chunk:
                        continue
                    buf.extend(chunk)
                    if len(buf) > MAX_SCRIP_MASTER_BYTES:
                        raise BrokerError("Instrument list exceeded 100 MB safety cap")
                master = json.loads(buf.decode("utf-8"))
            except BrokerError:
                raise
            except (requests.RequestException, ValueError) as e:
                raise BrokerError(f"Instrument list download failed ({type(e).__name__})") from e
            if not isinstance(master, list):
                raise BrokerError("Instrument list returned unexpected JSON format")
            tmp = cache.with_suffix(".json.tmp")
            try:
                fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as fp:
                    fp.write(json.dumps(master))
                os.replace(tmp, cache)
            except OSError as e:
                log.warning("Could not cache scrip master: %s", type(e).__name__)

        # Strictly NSE cash equities (-EQ). Excludes NFO futures/options, indices, CDS, MCX, bonds (-BE/-BZ/-GS etc.).
        equities: dict[str, str] = {}
        for row in master:
            if not isinstance(row, dict):
                continue
            if row.get("exch_seg") != "NSE":
                continue
            raw_sym = str(row.get("symbol") or "")
            tok = str(row.get("token") or "").strip()
            if not raw_sym.endswith("-EQ") or not tok:
                continue
            sym = raw_sym[:-3].strip().upper()
            if "NSETEST" in sym:
                continue
            if _SYM_RE.fullmatch(sym):
                equities[sym] = tok
        return dict(sorted(equities.items()))

    def fetch_candles(self, token: str, interval_api: str, start: datetime, end: datetime) -> list[tuple[str, float, float, float, float, float]]:
        data = self._post(
            "/rest/secure/angelbroking/historical/v1/getCandleData",
            {
                "exchange": "NSE",
                "symboltoken": token,
                "interval": interval_api,
                "fromdate": start.strftime("%Y-%m-%d %H:%M"),
                "todate": end.strftime("%Y-%m-%d %H:%M"),
            },
            auth=True,
            throttle=True,
        )
        if not data.get("status"):
            code = str(data.get("errorcode") or data.get("errorCode") or "unknown")
            msg = " ".join(str(data.get("message") or "").split())[:100]
            detail = f"{code}: {msg}" if msg else code
            raise BrokerError(f"getCandleData failed ({detail})")
        rows = data.get("data") or []
        if not isinstance(rows, list):
            raise BrokerError("getCandleData returned unexpected data format")
        out: list[tuple[str, float, float, float, float, float]] = []
        for row in rows:
            try:
                t, o, h, l, c, v = row
                ts = datetime.fromisoformat(str(t)).astimezone(IST).isoformat()
                out.append((ts, float(o), float(h), float(l), float(c), float(v)))
            except (TypeError, ValueError):
                continue
        return out


class CheckpointDB:
    """SQLite checkpoint tracking completed (symbol, tf, chunk_start, chunk_end) chunks."""

    def __init__(self, path: Path):
        self.conn = sqlite3.connect(str(path))
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chunks (
                sym TEXT NOT NULL,
                tf TEXT NOT NULL,
                start_d TEXT NOT NULL,
                end_d TEXT NOT NULL,
                status TEXT NOT NULL,
                rows INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (sym, tf, start_d, end_d)
            )
            """
        )
        self.conn.commit()
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass

    def is_done(self, sym: str, tf: str, start_d: str, end_d: str) -> bool:
        cur = self.conn.execute(
            "SELECT status FROM chunks WHERE sym = ? AND tf = ? AND start_d = ? AND end_d = ?",
            (sym, tf, start_d, end_d),
        )
        row = cur.fetchone()
        return bool(row and row[0] in ("ok", "empty"))

    def mark(self, sym: str, tf: str, start_d: str, end_d: str, status: str, rows: int) -> None:
        self.conn.execute(
            """
            INSERT INTO chunks (sym, tf, start_d, end_d, status, rows, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(sym, tf, start_d, end_d) DO UPDATE SET
                status = excluded.status,
                rows = excluded.rows,
                updated_at = excluded.updated_at
            """,
            (sym, tf, start_d, end_d, status, int(rows), datetime.now(IST).isoformat()),
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


def _date_chunks(end_day: date, total_days: int, chunk_days: int) -> list[tuple[date, date]]:
    """Build chronological (start_date, end_date) chunks covering the last `total_days` up to `end_day`."""
    start_day = end_day - timedelta(days=max(1, total_days) - 1)
    chunks: list[tuple[date, date]] = []
    cur = start_day
    while cur <= end_day:
        nxt = min(end_day, cur + timedelta(days=chunk_days - 1))
        chunks.append((cur, nxt))
        cur = nxt + timedelta(days=1)
    return chunks


def _merge_write_csv_gz(path: Path, new_rows: list[tuple[str, float, float, float, float, float]]) -> int:
    """Merge `new_rows` into a sorted, timestamp-deduplicated gzip CSV atomically."""
    by_ts: dict[str, tuple[float, float, float, float, float]] = {}
    if path.exists():
        try:
            with gzip.open(path, "rt", encoding="utf-8", newline="") as fp:
                reader = csv.reader(fp)
                header = next(reader, None)
                if header and header[0] == "timestamp":
                    for row in reader:
                        if len(row) != 6:
                            continue
                        by_ts[row[0]] = (float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5]))
        except (OSError, ValueError) as e:
            log.warning("Could not read existing %s (%s); rewriting with fetched chunk", path.name, type(e).__name__)

    for ts, o, h, l, c, v in new_rows:
        by_ts[ts] = (o, h, l, c, v)

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".csv.gz.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as raw_fp:
        with gzip.GzipFile(fileobj=raw_fp, mode="wb") as gz_fp:
            text_lines = ["timestamp,open,high,low,close,volume\n"]
            for ts in sorted(by_ts):
                o, h, l, c, v = by_ts[ts]
                text_lines.append(f"{ts},{o:.4f},{h:.4f},{l:.4f},{c:.4f},{v:.2f}\n")
            gz_fp.write("".join(text_lines).encode("utf-8"))
    os.replace(tmp, path)
    return len(by_ts)


def _load_symbols_file(path: Path) -> list[str]:
    out: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        item = line.split("#", 1)[0].strip().upper()
        if item.endswith("-EQ"):
            item = item[:-3]
        if item and _SYM_RE.fullmatch(item):
            out.append(item)
    return list(dict.fromkeys(out))


def _parse_intervals(raw: str) -> list[str]:
    items = [x.strip().lower() for x in raw.split(",") if x.strip()]
    invalid = [x for x in items if x not in INTERVAL_SPECS]
    if invalid:
        raise ValueError(f"Unsupported interval(s): {', '.join(invalid)}. Allowed: {', '.join(INTERVAL_SPECS)}")
    if not items:
        raise ValueError("At least one interval is required")
    return list(dict.fromkeys(items))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Download historical OHLCV candle data for all NSE -EQ intraday stocks from Angel One SmartAPI.",
    )
    p.add_argument(
        "--intervals",
        default=",".join(DEFAULT_PRIORITY_INTERVALS),
        help="Comma-separated timeframes in download priority order (default: 15m,5m,1m,3m,10m).",
    )
    p.add_argument(
        "--days",
        type=int,
        default=0,
        help="Lookback days for every interval (0 = per-interval defaults: 15m=180d, 5m=180d, 1m=60d, 3m=60d, 10m=90d).",
    )
    p.add_argument("--end-date", default="", help="End date YYYY-MM-DD in IST (default: today).")
    p.add_argument("--symbols", default="", help="Optional comma-separated NSE symbols (default: all NSE -EQ).")
    p.add_argument("--symbols-file", default="", help="Optional file with one NSE symbol per line.")
    p.add_argument("--priority-file", default="", help="Optional watchlist file downloaded first within each timeframe.")
    p.add_argument("--limit", type=int, default=0, help="Optional cap on number of symbols (0 = all).")
    p.add_argument("--out", default="data", help="Output directory for candles/ and checkpoint.sqlite (default: ./data).")
    p.add_argument("--env-file", default=".env", help="Path to .env file with Angel One credentials (default: ./.env).")
    p.add_argument("--min-gap", type=float, default=2.2, help="Minimum seconds between API calls (default: 2.2).")
    p.add_argument("--retries", type=int, default=4, help="Max retries per rate-limited/failed request (default: 4).")
    p.add_argument("--force", action="store_true", help="Re-download chunks even if checkpoint says ok/empty.")
    p.add_argument("--login-only", action="store_true", help="Authenticate and save encrypted session cache, then exit.")
    p.add_argument("--dry-run", action="store_true", help="Print the download plan and ETA without calling Angel One.")
    return p


def main() -> int:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    try:
        intervals = _parse_intervals(args.intervals)
    except ValueError as e:
        log.error("%s", e)
        return 2

    if args.days < 0:
        log.error("--days must be >= 0")
        return 2

    end_day = date.fromisoformat(args.end_date) if args.end_date else datetime.now(IST).date()
    data_dir = Path(args.out).resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(data_dir, 0o700)
    except OSError:
        pass

    env_path = Path(args.env_file)
    if env_path.exists():
        load_dotenv(env_path)

    client = AngelHistoryClient(
        api_key=os.getenv("ANGEL_API_KEY", "").strip(),
        client_code=os.getenv("ANGEL_CLIENT_CODE", "").strip(),
        pin=os.getenv("ANGEL_PIN", "").strip(),
        totp_secret=os.getenv("ANGEL_TOTP_SECRET", "").strip().replace(" ", ""),
        session_cache_key=os.getenv("SESSION_CACHE_KEY", "").strip(),
        data_dir=data_dir,
        min_gap=args.min_gap,
        retries=args.retries,
        require_creds=not args.dry_run,
    )

    if args.dry_run:
        equities = client.load_nse_equities()
    else:
        client.login()
        if args.login_only:
            log.info("Login complete; exiting (--login-only).")
            return 0
        equities = client.load_nse_equities()

    # Build ordered symbol list (priority watchlist first, then remaining NSE -EQ alphabetically).
    requested: Optional[list[str]] = None
    if args.symbols:
        requested = []
        for raw in args.symbols.split(","):
            sym = raw.strip().upper()
            if sym.endswith("-EQ"):
                sym = sym[:-3]
            if sym and _SYM_RE.fullmatch(sym):
                requested.append(sym)
        requested = list(dict.fromkeys(requested))
    elif args.symbols_file:
        requested = _load_symbols_file(Path(args.symbols_file))

    if requested is not None:
        ordered_syms = [s for s in requested if s in equities]
        missing = [s for s in requested if s not in equities]
        if missing:
            log.warning("Skipping %d unknown/non-EQ symbol(s): %s", len(missing), ", ".join(missing[:15]))
    else:
        ordered_syms = list(equities.keys())

    if args.priority_file:
        prio = [s for s in _load_symbols_file(Path(args.priority_file)) if s in equities and s in ordered_syms]
        prio_set = set(prio)
        ordered_syms = prio + [s for s in ordered_syms if s not in prio_set]

    if args.limit > 0:
        ordered_syms = ordered_syms[: args.limit]

    # Build chunk schedule per timeframe in priority order.
    tf_plans: list[tuple[str, str, list[tuple[date, date]]]] = []
    total_chunks = 0
    for tf in intervals:
        api_name, max_chunk_d, default_days = INTERVAL_SPECS[tf]
        use_days = args.days if args.days > 0 else default_days
        chunks = _date_chunks(end_day, use_days, max_chunk_d)
        tf_plans.append((tf, api_name, chunks))
        total_chunks += len(ordered_syms) * len(chunks)

    est_sec = total_chunks * max(0.5, args.min_gap)
    est_hr = est_sec / 3600.0
    log.info(
        "Plan: %d NSE -EQ equities | priority=%s | end=%s | total_requests=%d | min_gap=%.1fs | rough_eta=%.2fh",
        len(ordered_syms),
        ",".join(intervals),
        end_day,
        total_chunks,
        args.min_gap,
        est_hr,
    )
    for tf, api_name, chunks in tf_plans:
        log.info("  TF %-3s (%s): %d chunk(s) [%s .. %s]", tf, api_name, len(chunks), chunks[0][0], chunks[-1][1])

    if args.dry_run:
        return 0

    ckpt = CheckpointDB(data_dir / "checkpoint.sqlite")
    fetched = skipped = errors = empty = consecutive_errors = 0
    max_consecutive_errors = 10
    aborted = False
    started = time.time()

    try:
        for tf, api_name, chunks in tf_plans:
            log.info("=== Starting timeframe %s (%s) across %d equities ===", tf, api_name, len(ordered_syms))
            tf_dir = data_dir / "candles" / tf
            for idx, sym in enumerate(ordered_syms, start=1):
                if _stop_requested or aborted:
                    break
                tok = equities[sym]
                out_file = tf_dir / f"{sym}.csv.gz"
                for c_start, c_end in chunks:
                    if _stop_requested or aborted:
                        break
                    s_key, e_key = c_start.isoformat(), c_end.isoformat()
                    if not args.force and ckpt.is_done(sym, tf, s_key, e_key):
                        skipped += 1
                        continue
                    dt_start = datetime(c_start.year, c_start.month, c_start.day, 9, 15, tzinfo=IST)
                    dt_end = datetime(c_end.year, c_end.month, c_end.day, 15, 30, tzinfo=IST)
                    try:
                        rows = client.fetch_candles(tok, api_name, dt_start, dt_end)
                    except BrokerError as e:
                        errors += 1
                        consecutive_errors += 1
                        ckpt.mark(sym, tf, s_key, e_key, "error", 0)
                        log.warning("[%s %d/%d] %s %s..%s failed: %s", tf, idx, len(ordered_syms), sym, s_key, e_key, e)
                        if consecutive_errors >= max_consecutive_errors:
                            log.error(
                                "Stopping after %d consecutive errors to avoid flooding Angel One; re-login and resume with --end-date %s",
                                consecutive_errors, end_day,
                            )
                            aborted = True
                            break
                        continue
                    consecutive_errors = 0
                    if rows:
                        total_rows = _merge_write_csv_gz(out_file, rows)
                        ckpt.mark(sym, tf, s_key, e_key, "ok", len(rows))
                        fetched += 1
                        log.info(
                            "[%s %d/%d] %s %s..%s -> +%d rows (file total %d)",
                            tf, idx, len(ordered_syms), sym, s_key, e_key, len(rows), total_rows,
                        )
                    else:
                        ckpt.mark(sym, tf, s_key, e_key, "empty", 0)
                        empty += 1
                        log.info(
                            "[%s %d/%d] %s %s..%s -> 0 rows (empty)",
                            tf, idx, len(ordered_syms), sym, s_key, e_key,
                        )
            if _stop_requested or aborted:
                break
    finally:
        ckpt.close()
        elapsed = time.time() - started
        log.info(
            "Done in %.1fs | fetched=%d skipped=%d empty=%d errors=%d | output=%s",
            elapsed, fetched, skipped, empty, errors, data_dir / "candles",
        )
    if _stop_requested:
        return 130
    return 1 if aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
