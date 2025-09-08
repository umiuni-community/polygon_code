You’re authenticated fine now — the failure is because you’re asking for 2000-08-01 → 2000-08-05 trades, and Polygon’s stock tick-level data only goes back to 2004. Anything earlier returns “plan doesn’t include this data timeframe.”

i think even more after.

python download_trades_generic.py \
  --tickers-file tickers.txt \
  --start "2024-08-01" \
  --end   "2024-08-05" \
  --format csv --split-by-day \
  --api-key "dxfvb0LSAGQxvPpTs5jlXT8Ou81k9pHc"

(base) cwangpb@RPU-CWANGP-03WR polygon % python download_trades_generic.py \
  --tickers-file tickers.txt \
  --start "2015-01-01" \
  --end   "2015-01-05" \
  --format csv --split-by-day \
  --api-key "dxfvb0LSAGQxvPpTs5jlXT8Ou81k9pHc"

python download_trades_generic_v2.py \
  --tickers-file tickers.txt \
  --start "2016-01-01" \
  --end   "2025-09-06" \
  --format csv --split-by-day \
  --api-key "dxfvb0LSAGQxvPpTs5jlXT8Ou81k9pHc"
