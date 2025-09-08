#!/usr/bin/env python3
"""
Generic Polygon trade downloader.

Features
- Any ticker(s): --tickers "AAPL,MSFT" OR --tickers-file tickers.txt
- Date/datetime range in UTC: "YYYY-MM-DD" or "YYYY-MM-DD HH:MM[:SS]"
- Output formats: parquet (default), csv, json
- Optional split-by-day saves each day's trades into its own file
- Gentle throttling and basic retries

Usage examples
  python download_trades_generic.py \
      --tickers "SPY" \
      --start "2025-08-29 09:30" \
      --end   "2025-08-29 16:00" \
      --format parquet --out ./data/raw

  python download_trades_generic.py \
      --tickers-file tickers.txt \
      --start "2025-08-01" \
      --end   "2025-08-05" \
      --format csv --split-by-day

Requirements
  pip install polygon-api-client pandas pyarrow

Auth
  Set env POLYGON_API_KEY or pass --api-key
"""

import os
import time
import logging
import argparse
from pathlib import Path
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict, Any, Iterable

import pandas as pd
from polygon import RESTClient


# ------------------------ Utilities ------------------------

def parse_datetime_to_ns(datetime_str: str) -> int:
    """
    Parse datetime string to nanosecond timestamp (UTC).
    Supports:
      - YYYY-MM-DD
      - YYYY-MM-DD HH:MM
      - YYYY-MM-DD HH:MM:SS
    """
    try:
        parts = datetime_str.split()
        if len(parts) == 2 and len(parts[1].split(':')) == 3:
            dt = datetime.strptime(datetime_str, "%Y-%m-%d %H:%M:%S")
        elif len(parts) == 2 and len(parts[1].split(':')) == 2:
            dt = datetime.strptime(datetime_str, "%Y-%m-%d %H:%M")
        else:
            dt = datetime.strptime(datetime_str, "%Y-%m-%d")
        dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1_000_000_000)
    except ValueError as e:
        raise ValueError(
            f"Invalid datetime format '{datetime_str}'. "
            f"Use YYYY-MM-DD, YYYY-MM-DD HH:MM, or YYYY-MM-DD HH:MM:SS."
        ) from e


def ns_to_iso_utc(ns: int) -> str:
    return datetime.utcfromtimestamp(ns / 1_000_000_000).replace(tzinfo=timezone.utc).isoformat()


def save_df(df: pd.DataFrame, path: Path, fmt: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "parquet":
        df.to_parquet(path, index=False)
    elif fmt == "csv":
        df.to_csv(path, index=False)
    elif fmt == "json":
        df.to_json(path, orient="records", date_format="iso")
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    return str(path)


def daterange_utc(start_dt: datetime, end_dt: datetime) -> Iterable[datetime]:
    """Yield midnight-UTC day boundaries from start (inclusive) to end (exclusive)."""
    current = datetime(start_dt.year, start_dt.month, start_dt.day, tzinfo=timezone.utc)
    stop = datetime(end_dt.year, end_dt.month, end_dt.day, tzinfo=timezone.utc)
    # ensure coverage: if end has time after midnight, include that last partial day
    if end_dt.time() != datetime.min.time():
        stop = stop + timedelta(days=1)
    while current < stop:
        yield current
        current += timedelta(days=1)


def chunk_range_by_day(start_ns: int, end_ns: int) -> List[tuple]:
    """Return list of (chunk_start_ns, chunk_end_ns) split by UTC days."""
    start_dt = datetime.utcfromtimestamp(start_ns / 1e9).replace(tzinfo=timezone.utc)
    end_dt = datetime.utcfromtimestamp(end_ns / 1e9).replace(tzinfo=timezone.utc)
    chunks = []
    for day_start in daterange_utc(start_dt, end_dt):
        day_end = day_start + timedelta(days=1)
        chunk_start = max(start_dt, day_start)
        chunk_end = min(end_dt, day_end)
        if chunk_start < chunk_end:
            chunks.append((
                int(chunk_start.timestamp() * 1e9),
                int(chunk_end.timestamp() * 1e9)
            ))
    return chunks


def build_year_month_dir(base: Path, ticker: str, dt: datetime) -> Path:
    """
    Construct <base>/<ticker>/<YYYY>/<MM> directory.
    """
    year = dt.strftime("%Y")
    month = dt.strftime("%m")
    return base / ticker / year / month


# ------------------------ Core download ------------------------

def fetch_trades_df(
    client: RESTClient,
    ticker: str,
    start_ns: int,
    end_ns: int,
    page_delay: float = 0.0,
    retries: int = 3,
    backoff: float = 1.5,
) -> pd.DataFrame:
    """
    Fetch trades for [start_ns, end_ns) into a DataFrame.
    polygon.RESTClient.list_trades handles pagination internally.
    """
    attempt = 0
    rows: List[Dict[str, Any]] = []

    while True:
        try:
            it = client.list_trades(
                ticker=ticker,
                timestamp_gte=start_ns,
                timestamp_lt=end_ns,
                order="asc",
                limit=5000,
            )
            # Gentle delay every N records if requested
            N = 10_000
            counter = 0
            for trade in it:
                rows.append({
                    "timestamp": getattr(trade, "sip_timestamp", None),
                    "participant_timestamp": getattr(trade, "participant_timestamp", None),
                    "price": getattr(trade, "price", None),
                    "size": getattr(trade, "size", None),
                    "exchange": getattr(trade, "exchange", None),
                    "conditions": getattr(trade, "conditions", None),
                    "trade_id": getattr(trade, "id", None),
                    "sequence_number": getattr(trade, "sequence_number", None),
                })
                counter += 1
                if page_delay and counter % N == 0:
                    time.sleep(page_delay)

            break  # success
        except Exception as e:
            attempt += 1
            if attempt > retries:
                logging.exception(f"[{ticker}] Failed after {retries} retries: {e}")
                raise
            sleep_s = backoff ** attempt
            logging.warning(f"[{ticker}] Error: {e} | retry {attempt}/{retries} in {sleep_s:.1f}s")
            time.sleep(sleep_s)

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)

    # Convert ns timestamps to UTC datetimes
    if "timestamp" in df.columns and not df["timestamp"].isna().all():
        df["datetime"] = pd.to_datetime(df["timestamp"], unit="ns", utc=True)
    if "participant_timestamp" in df.columns and not df["participant_timestamp"].isna().all():
        df["participant_datetime"] = pd.to_datetime(df["participant_timestamp"], unit="ns", utc=True)

    return df


def download_for_ticker(
    client: RESTClient,
    ticker: str,
    start_str: str,
    end_str: str,
    out_dir: Path,
    fmt: str,
    split_by_day: bool,
    inter_chunk_delay: float,
) -> List[str]:
    """Download a single ticker's trades, save to disk, and return list of file paths."""
    start_ns = parse_datetime_to_ns(start_str)
    end_ns = parse_datetime_to_ns(end_str)
    saved_files: List[str] = []

    if split_by_day:
        chunks = chunk_range_by_day(start_ns, end_ns)
        logging.info(f"[{ticker}] Splitting into {len(chunks)} day-chunk(s).")
        for i, (chunk_start, chunk_end) in enumerate(chunks, 1):
            logging.info(f"[{ticker}] Chunk {i}/{len(chunks)}: {ns_to_iso_utc(chunk_start)} -> {ns_to_iso_utc(chunk_end)}")
            df = fetch_trades_df(client, ticker, chunk_start, chunk_end)
            if df.empty:
                logging.info(f"[{ticker}] No trades in chunk {i}.")
            else:
                # Year/Month based on the day (chunk_start)
                day_dt = datetime.utcfromtimestamp(chunk_start / 1e9).replace(tzinfo=timezone.utc)
                ym_dir = build_year_month_dir(out_dir, ticker, day_dt)
                day_str = day_dt.strftime("%Y-%m-%d")
                out_path = ym_dir / f"{ticker}_{day_str}.{fmt}"
                saved_files.append(save_df(df, out_path, fmt))
            if inter_chunk_delay:
                time.sleep(inter_chunk_delay)
    else:
        df = fetch_trades_df(client, ticker, start_ns, end_ns)
        if df.empty:
            logging.warning(f"[{ticker}] No trades found in the specified range.")
        else:
            # Place the combined file under the START date's year/month folder
            start_dt = datetime.utcfromtimestamp(start_ns / 1e9).replace(tzinfo=timezone.utc)
            ym_dir = build_year_month_dir(out_dir, ticker, start_dt)
            safe_start = start_str.replace(" ", "_").replace(":", "-")
            safe_end = end_str.replace(" ", "_").replace(":", "-")
            out_path = ym_dir / f"{ticker}_{safe_start}_{safe_end}.{fmt}"
            saved_files.append(save_df(df, out_path, fmt))

    return saved_files


# ------------------------ CLI ------------------------

def parse_tickers(args) -> List[str]:
    tickers: List[str] = []
    if args.tickers:
        tickers.extend([t.strip().upper() for t in args.tickers.split(",") if t.strip()])
    if args.tickers_file:
        with open(args.tickers_file, "r", encoding="utf-8") as f:
            for line in f:
                t = line.strip()
                if t:
                    tickers.append(t.upper())
    if not tickers:
        raise SystemExit("No tickers provided. Use --tickers or --tickers-file.")
    return sorted(set(tickers))


def main():
    parser = argparse.ArgumentParser(description="Generic Polygon trades downloader.")
    parser.add_argument("--tickers", help="Comma-separated tickers, e.g. 'SPY,AAPL,MSFT'.")
    parser.add_argument("--tickers-file", help="Path to a text file with one ticker per line.")
    parser.add_argument("--start", required=True, help="Start (UTC): 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM[:SS]'.")
    parser.add_argument("--end", required=True, help="End   (UTC): 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM[:SS]'.")
    parser.add_argument("--format", choices=["parquet", "csv", "json"], default="parquet", help="Output format.")
    parser.add_argument("--out", default="./data/raw", help="Output base directory (default: ./data/raw).")
    parser.add_argument("--api-key", default=os.getenv("POLYGON_API_KEY"), help="Polygon API key (or set POLYGON_API_KEY).")
    parser.add_argument("--page-delay", type=float, default=0.0, help="Sleep seconds every ~10k rows (gentle throttle).")
    parser.add_argument("--ticker-delay", type=float, default=0.5, help="Sleep seconds between tickers.")
    parser.add_argument("--chunk-delay", type=float, default=0.1, help="Sleep seconds between day-chunks when --split-by-day.")
    parser.add_argument("--split-by-day", action="store_true", help="Save one file per UTC day (recommended for long ranges).")
    parser.add_argument("--log-level", default="INFO", help="Logging level (INFO, DEBUG, etc.)")
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s"
    )

    if not args.api_key:
        raise SystemExit("Polygon API key is required. Set POLYGON_API_KEY or pass --api-key.")

    tickers = parse_tickers(args)
    out_dir = Path(args.out)
    client = RESTClient(args.api_key)

    logging.info(f"Tickers: {', '.join(tickers)}")
    logging.info(f"Range (UTC): {args.start} -> {args.end}")
    logging.info(f"Output: {out_dir.resolve()} | Format: {args.format} | Split-by-day: {args.split_by_day}")

    all_files: Dict[str, List[str]] = {}

    for i, tkr in enumerate(tickers, 1):
        logging.info(f"=== [{i}/{len(tickers)}] {tkr} ===")
        files = download_for_ticker(
            client=client,
            ticker=tkr,
            start_str=args.start,
            end_str=args.end,
            out_dir=out_dir,
            fmt=args.format,
            split_by_day=args.split_by_day,
            inter_chunk_delay=args.chunk_delay,
        )
        all_files[tkr] = files
        if args.ticker_delay and i < len(tickers):
            time.sleep(args.ticker_delay)

    # Summary
    for tkr, files in all_files.items():
        if files:
            logging.info(f"[{tkr}] Saved {len(files)} file(s):")
            for p in files:
                logging.info(f"  - {p}")
        else:
            logging.info(f"[{tkr}] No files saved.")


if __name__ == "__main__":
    main()

