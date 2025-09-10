#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
PAXG BUY-SIGNAL (Indicator-Only) — 15m->1h with 45m K–D Filter, Live via KuCoin
===============================================================================

What this script does
---------------------
• Fetches ~11 days of **15-minute** candles from KuCoin (REST) to cover 1h EMA200 needs.
• Derives:
    - **1h** OHLCV (for the bias indicator) by aggregating 4×15m.
    - **45m** OHLCV (for the K–D distance filter) by aggregating 3×15m.
• Computes ONLY the indicator:
    - Heikin-Ashi (optional) source for indicator
    - EMA/SMA/RSI/MACD/Bollinger/Breakout/ROC votes -> bias
    - K–D distance (from 45m) -> allow_trades
    - BUY signal = bias crosses UP through threshold AND allow_trades is True
• Subscribes to **15m** WebSocket klines:
    - Updates the 15m dataframe as live candles arrive
    - Re-aggregates the **tail** for 45m & 1h (fast)
    - Recomputes indicator and beeps + prints once per hour candle when a new BUY crossover occurs
• Prints regular **heartbeat** messages, so you know the script/WS are alive.

Notes
-----
• Everything runs in **UTC** internally. All timestamps printed as UTC.
• We keep a **rolling window** for the 15m dataframe to keep it fast over time.
"""

import asyncio
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import requests
import websockets
import threading
from zoneinfo import ZoneInfo

# ============================== User Config ==============================
BERLIN_TZ = ZoneInfo("Europe/Berlin")

SYMBOL = "PAXG-USDT"

# Indicator inputs
BIAS_THRESHOLD = 0.2       # Bias must cross UP through this value to alert
KD_DISTANCE_THRESHOLD = 10 # K–D distance (45m) must be greater than this to allow trades
USE_HEIKIN_ASHI = True     # Use Heikin-Ashi prices for indicator source

# Bootstrap size: ~11 days of 15m bars (≈ 11 * 24 * 4 = 1056 bars)
# We need >= 800 bars to compute 1h EMA200 (200*4=800) + some cushion.
BOOTSTRAP_DAYS_15M = 11

# Rolling windows to keep computations fast
MAX_15M_ROWS = 3000        # cap the in-memory 15m bars (drop older ones)
TAIL_15M_FOR_RESAMPLE = 1200  # tail slice for re-aggregating 1h/45m each WS update

# REST base
KU_REST = "https://api.kucoin.com"

# WebSocket receive soft-timeout (triggers ping + potential reconnect) ---
WS_RECV_TIMEOUT = 120  # seconds


# ============================== Helpers ==============================

def fmt_both(ts_utc: datetime) -> str:
    """Return 'UTC=..., Berlin=...' for a UTC-aware datetime."""
    if ts_utc is None:
        return "UTC=N/A, Berlin=N/A"
    ts_berlin = ts_utc.astimezone(BERLIN_TZ)
    #return (f"UTC={ts_utc.strftime('%Y-%m-%d %H:%M:%S %Z')}, Berlin={ts_berlin.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    return (f"Berlin={ts_berlin.strftime('%Y-%m-%d %H:%M:%S %Z')}")

def now_utc():
    return datetime.now(timezone.utc)

def dt_to_ts(dt: datetime) -> int:
    """UTC datetime -> epoch seconds (int)."""
    return int(dt.replace(tzinfo=timezone.utc).timestamp())

def safe_beep():
    """Play beep sound in background thread so it won't block event loop."""
    print("\nBuy Signal is emitted....\n", flush=True)
    def _do_beep():
        try:
            if os.name == "nt":
                import winsound
                winsound.Beep(500, 350)
                winsound.Beep(600, 350)
                winsound.Beep(700, 350)
                winsound.Beep(800, 350)
                winsound.Beep(900, 350)
                winsound.Beep(1000, 1000)
            else:
                print("\a", end="", flush=True)
        except Exception:
            pass

    threading.Thread(target=_do_beep, daemon=True).start()


# ============================== Indicators ==============================

def ema(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(span=n, adjust=False).mean()

def sma(s: pd.Series, n: int) -> pd.Series:
    return s.rolling(window=n, min_periods=n).mean()

def rsi(s: pd.Series, n: int = 14) -> pd.Series:
    delta = s.diff()
    up = delta.clip(lower=0.0)
    down = -delta.clip(upper=0.0)
    roll_up = up.ewm(alpha=1/n, adjust=False).mean()
    roll_down = down.ewm(alpha=1/n, adjust=False).mean()
    rs = roll_up / roll_down.replace(0, np.nan)
    return (100 - 100 / (1 + rs)).fillna(50.0)

def macd(s: pd.Series, fast: int, slow: int, sig: int):
    m = ema(s, fast) - ema(s, slow)
    signal = ema(m, sig)
    hist = m - signal
    return m, signal, hist

def bollinger(s: pd.Series, n: int = 20, k: float = 2.0):
    basis = sma(s, n)
    std = s.rolling(window=n, min_periods=n).std()
    upper = basis + k*std
    lower = basis - k*std
    return basis, upper, lower

def highest(s: pd.Series, n: int) -> pd.Series:
    return s.rolling(window=n, min_periods=n).max()

def lowest(s: pd.Series, n: int) -> pd.Series:
    return s.rolling(window=n, min_periods=n).min()

def roc_pct(s: pd.Series, n: int) -> pd.Series:
    return (s - s.shift(n)) / s.shift(n) * 100.0

def stochastic_k(close: pd.Series, high: pd.Series, low: pd.Series, n: int = 14) -> pd.Series:
    ll = lowest(low, n)
    hh = highest(high, n)
    k = (close - ll) / (hh - ll) * 100.0
    return k.replace([np.inf, -np.inf], np.nan)

def heikin_ashi(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build Heikin-Ashi OHLC from raw OHLC.
    Returns columns: ha_open, ha_high, ha_low, ha_close, same index as input.
    """
    ha_close = (df["open"] + df["high"] + df["low"] + df["close"]) / 4.0
    ha_open = np.empty(len(df))
    for i in range(len(df)):
        if i == 0:
            ha_open[i] = (df["open"].iloc[i] + df["close"].iloc[i]) / 2.0
        else:
            ha_open[i] = (ha_open[i-1] + ha_close.iloc[i-1]) / 2.0
    ha_high = np.maximum.reduce([df["high"], ha_open, ha_close])
    ha_low  = np.minimum.reduce([df["low"],  ha_open, ha_close])
    return pd.DataFrame({
        "ha_open": ha_open,
        "ha_high": ha_high,
        "ha_low":  ha_low,
        "ha_close": ha_close
    }, index=df.index)


# ============================== REST: 15m only ==============================

def fetch_15m_rest(symbol: str, start_ts: int, end_ts: int) -> pd.DataFrame:
    """
    Fetch 15m candles from KuCoin REST between start_ts and end_ts (inclusive).
    Returns ascending (UTC) DataFrame: open, high, low, close, volume, turnover.

    Endpoint: GET /api/v1/market/candles
    Response rows are reverse-chronological: [time, open, close, high, low, volume, turnover]
    """

    url = f"{KU_REST}/api/v1/market/candles"
    step_seconds = 15 * 60 * 1500

    rows = []
    t0 = start_ts
    while t0 < end_ts:
        t1 = min(end_ts, t0 + step_seconds - 1)
        params = {"symbol": symbol, "type": "15min", "startAt": t0, "endAt": t1}
        r = requests.get(url, params=params, timeout=20)
        r.raise_for_status()
        data = r.json().get("data", [])
        rows.extend(data)
        t0 = t1 + 1
        time.sleep(0.1)

    if not rows:
        raise RuntimeError("No 15m data returned from KuCoin.")

    parsed = []
    for r in rows:
        t, o, c, h, l, v, tv = r
        parsed.append({
            "time": int(t),
            "open": float(o),
            "close": float(c),
            "high": float(h),
            "low": float(l),
            "volume": float(v),
            "turnover": float(tv),
        })

    df = pd.DataFrame(parsed)
    df = df.drop_duplicates(subset=["time"]).sort_values("time")       # ensure ascending by time
    df.index = pd.to_datetime(df["time"], unit="s", utc=True)          # build index from *this* df
    df = df.drop(columns=["time"])
    df.index.name = None
    return df


def bootstrap_history_15m(days: int) -> pd.DataFrame:
    """
    Download ~N days of 15m candles ending on the latest closed 15m bar.
    We align 'end' to the 15m boundary to avoid partial bars.
    """
    end = now_utc().replace(second=0, microsecond=0)
    end = end - timedelta(minutes=end.minute % 15)  # snap to 00/15/30/45
    start = end - timedelta(days=days)
    print(f"[REST] Bootstrap 15m: {days} days | {fmt_both(start)} -> {fmt_both(end)}", flush=True)
    df_15m = fetch_15m_rest(SYMBOL, dt_to_ts(start), dt_to_ts(end))
    print(f"[REST] Bootstrap complete: {len(df_15m)}x 15m bars | First={fmt_both(df_15m.index[0])}  Last={fmt_both(df_15m.index[-1])}", flush=True)
    return df_15m


# ============================== Aggregations from 15m ==============================

def resample_ohlcv(df: pd.DataFrame, rule: str) -> pd.DataFrame:
    """
    Resample OHLCV to a higher timeframe using standard aggregations.
    - open: first
    - high: max
    - low:  min
    - close:last
    - volume/turnover: sum
    """
    out = pd.DataFrame({
        "open":     df["open"].resample(rule).first(),
        "high":     df["high"].resample(rule).max(),
        "low":      df["low"].resample(rule).min(),
        "close":    df["close"].resample(rule).last(),
        "volume":   df["volume"].resample(rule).sum(),
        "turnover": df["turnover"].resample(rule).sum(),
    }).dropna()
    return out

def build_1h_from_15m(df_15m: pd.DataFrame) -> pd.DataFrame:
    return resample_ohlcv(df_15m, "1h")

def build_45m_from_15m(df_15m: pd.DataFrame) -> pd.DataFrame:
    return resample_ohlcv(df_15m, "45min")


# ============================== K–D (45m) and Bias (1h) ==============================

def compute_kd_45m(df_45m: pd.DataFrame) -> pd.DataFrame:
    """
    Compute %K and %D on 45m candles, then KD distance.
    Returns columns: k_45, d_45, kd_distance (index = 45m buckets).
    """
    k = stochastic_k(df_45m["close"], df_45m["high"], df_45m["low"], 14)
    d = k.rolling(3, min_periods=1).mean()
    out = pd.DataFrame({"k_45": k, "d_45": d}, index=df_45m.index)
    out["kd_distance"] = (out["k_45"] - out["d_45"]).abs()
    return out

def compute_bias_1h(df_1h: pd.DataFrame) -> pd.Series:
    """
    Compute the 'bias' following your vote scheme on 1h source prices.
    Returns a Series aligned to df_1h.index.
    """
    # Choose source (Heikin-Ashi or raw)
    if USE_HEIKIN_ASHI:
        ha = heikin_ashi(df_1h)
        src_close = ha["ha_close"]
        src_high  = ha["ha_high"]
        src_low   = ha["ha_low"]
    else:
        src_close = df_1h["close"]
        src_high  = df_1h["high"]
        src_low   = df_1h["low"]

    # Indicators
    ema5   = ema(src_close, 5)
    ema10  = ema(src_close, 10)
    ema20  = ema(src_close, 20)
    ema50  = ema(src_close, 50)
    ema100 = ema(src_close, 100)
    ema200 = ema(src_close, 200)

    sma5  = sma(src_close, 5)
    sma10 = sma(src_close, 10)
    sma20 = sma(src_close, 20)
    sma50 = sma(src_close, 50)

    rsi14 = rsi(src_close, 14)

    macd1, signal1, _ = macd(src_close, 12, 26, 9)
    macd2, signal2, _ = macd(src_close, 20, 50, 10)
    macd3, signal3, _ = macd(src_close, 8, 21, 6)

    basis, upper, lower = bollinger(src_close, 20, 2.0)

    high5  = highest(src_high, 5)
    low5   = lowest(src_low, 5)
    high17 = highest(src_high, 17)
    low17  = lowest(src_low, 17)
    high21 = highest(src_high, 21)
    low21  = lowest(src_low, 21)

    roc13 = roc_pct(src_close, 13)
    roc27 = roc_pct(src_close, 27)
    daily_change = src_close / src_close.shift(1) - 1.0

    # Votes
    ema_trend_vote = (
        (ema5 > ema10).astype(int).replace(0, -1) +
        (ema5 > ema20).astype(int).replace(0, -1) +
        (ema10 > ema20).astype(int).replace(0, -1) +
        (ema10 > ema50).astype(int).replace(0, -1)
    )

    sma_trend_vote = (
        (sma5 > sma10).astype(int).replace(0, -1) +
        (sma5 > sma20).astype(int).replace(0, -1) +
        (sma10 > sma50).astype(int).replace(0, -1)
    )

    rsi_vote = np.where(rsi14 < 30, 1, np.where(rsi14 > 70, -1, 0))

    ema_fund_vote = (
        np.where(src_close < ema20  * 0.99 , 1, np.where(src_close > ema20  * 1.015, -1, 0)) +
        np.where(src_close < ema50  * 0.99 , 1, np.where(src_close > ema50  * 1.02 , -1, 0)) +
        np.where(src_close < ema100 * 0.985, 1, np.where(src_close > ema100 * 1.025, -1, 0)) +
        np.where(src_close < ema200 * 0.985, 1, np.where(src_close > ema200 * 1.05 , -1, 0))
    )

    macd_vote = (
        (macd1 > signal1).astype(int).replace(0, -1) +
        (macd2 > signal2).astype(int).replace(0, -1) +
        (macd3 > signal3).astype(int).replace(0, -1)
    )

    bb_vote = np.where(src_close < lower, 1, np.where(src_close > upper, -1, 0))

    breakout_vote = (
        np.where(src_close > high5 , 1, np.where(src_close < low5 , -1, 0)) +
        np.where(src_close > high17, 1, np.where(src_close < low17, -1, 0)) +
        np.where(src_close > high21, 1, np.where(src_close < low21, -1, 0))
    )

    roc_vote = (
        np.where((roc13 > 3.5) & (daily_change > 0.01), 1, np.where((roc13 < -3.5) & (daily_change < -0.01), -1, 0)) +
        np.where((roc27 > 2.0) & (daily_change > 0.01), 1, np.where((roc27 < -2.0) & (daily_change < -0.01), -1, 0))
    )

    total_votes = (
        ema_trend_vote + sma_trend_vote + rsi_vote + ema_fund_vote +
        macd_vote + bb_vote + breakout_vote + roc_vote
    )
    agent_count = 21
    bias = total_votes / agent_count
    return pd.Series(bias, index=df_1h.index, name="bias")


# ============================== Live WS (15m topic) ==============================

async def kucoin_ws_15m_loop(df_15m: pd.DataFrame):
    """
    Subscribe to 15m klines; update 15m dataframe; rebuild tail 1h/45m; compute indicator; beep+print on BUY cross.
    Also prints heartbeat logs periodically so you know it's alive.
    """
    # Obtain WS token via bullet-public
    bullet = requests.post(f"{KU_REST}/api/v1/bullet-public", timeout=20).json()
    instance = bullet["data"]["instanceServers"][0]
    token = bullet["data"]["token"]

    endpoint = instance["endpoint"]      # e.g., wss://ws-api-spot.kucoin.com/
    ping_interval = instance.get("pingInterval", 20000) / 1000.0  # seconds

    connect_id = str(uuid.uuid4()).replace("-", "")
    ws_url = f"{endpoint}?token={token}&acceptUserMessage=true&connectId={connect_id}"

    topic = f"/market/candles:{SYMBOL}_15min"

    # Track last alerted 1h candle start (epoch nanoseconds via .value) to avoid duplicates
    last_alerted_hour_start_ns = None

    # For heartbeat logging
    last_candle_ts = df_15m.index[-1] if len(df_15m) else None

    async with websockets.connect(ws_url, ping_interval=None) as ws:
        # Subscribe to 15m klines
        sub_msg = {
            "id": str(uuid.uuid4()),
            "type": "subscribe",
            "topic": topic,
            "privateChannel": False,
            "response": True
        }
        await ws.send(json.dumps(sub_msg))
        print(f"[WS] Subscribed to {topic}", flush=True)

        # Pinger task (KuCoin expects 'ping' frames)
        async def pinger():
            while True:
                try:
                    await ws.send(json.dumps({"id": str(uuid.uuid4()), "type": "ping"}))
                except Exception as e:
                    print(f"[WS] Pinger error: {e}", flush=True)
                    return
                await asyncio.sleep(ping_interval * 0.9)

        # Heartbeat printer task (with age since last WS msg)
        async def heartbeat():
            while True:
                ts = last_candle_ts.strftime("%Y-%m-%d %H:%M:%S %Z") if last_candle_ts is not None else "N/A"
                age = (now_utc() - last_candle_ts).total_seconds() if last_candle_ts is not None else float("nan")
                age_str = f"{int(age)}s since last 15m msg" if last_candle_ts is not None else "no msgs yet"
                print(f"[HB] Alive | Last 15m candle start: {ts_both} | 15m rows={len(df_15m)} | {age_str}", flush=True)
                await asyncio.sleep(30)  # every 30s

        pinger_task = asyncio.create_task(pinger())
        heartbeat_task = asyncio.create_task(heartbeat())

        try:
            while True:
                #soft timeout on recv; on timeout we ping; if ping fails we reconnect ---
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=WS_RECV_TIMEOUT)
                except asyncio.TimeoutError:
                    print(f"[WS] No messages for {WS_RECV_TIMEOUT}s — sending ping…", flush=True)
                    try:
                        await ws.send(json.dumps({"id": str(uuid.uuid4()), "type": "ping"}))
                    except Exception as e:
                        print(f"[WS] Ping failed ({e}) — connection likely dead, will reconnect…", flush=True)
                        break  # exit to finally -> tasks cancel -> outer loop reconnects
                    continue

                data = json.loads(msg)

                #log non-data control frames for visibility ---
                if data.get("type") != "message":
                    if data.get('type') != "pong":
                        print(f"[WS] Control frame: {data.get('type')}", flush=True)
                    continue
                if data.get("topic") != topic:
                    continue

                d = data.get("data", {})
                candles = d.get("candles", [])
                # Expected format: [startTime, open, close, high, low, volume, turnover]
                if len(candles) != 7:
                    continue

                start_ts = int(candles[0])
                o = float(candles[1]); c = float(candles[2])
                h = float(candles[3]); l = float(candles[4])
                v = float(candles[5]); tv = float(candles[6])

                idx_15 = pd.to_datetime(start_ts, unit="s", utc=True)
                df_15m.loc[idx_15, ["open", "close", "high", "low", "volume", "turnover"]] = [o, c, h, l, v, tv]
                df_15m.sort_index(inplace=True)

                # Update heartbeat reference
                last_candle_ts = idx_15

                # Prune old 15m rows to keep performance steady
                if len(df_15m) > MAX_15M_ROWS:
                    to_drop = len(df_15m) - MAX_15M_ROWS
                    drop_index = df_15m.index[:to_drop]
                    df_15m.drop(index=drop_index, inplace=True)
                    print(f"[PRUNE] Dropped {to_drop} old 15m rows | Kept={len(df_15m)}", flush=True)

                # Use only a tail slice for resampling (fast, sufficient for all indicators)
                tail_15m = df_15m.tail(TAIL_15M_FOR_RESAMPLE)

                # Build 45m & 1h from the 15m tail
                df_45m_tail = build_45m_from_15m(tail_15m)
                df_1h_tail  = build_1h_from_15m(tail_15m)

                # Compute KD (45m) and Bias (1h)
                kd_45m_tail = compute_kd_45m(df_45m_tail)
                bias_1h = compute_bias_1h(df_1h_tail)

                # Map the current 15m candle to its 1h bucket start (floor to hour)
                hour_bucket_start = idx_15.replace(minute=0, second=0, microsecond=0)

                # We need current and previous bias values at 1h resolution to detect crossover
                if hour_bucket_start in bias_1h.index:
                    bias_now = float(bias_1h.loc[hour_bucket_start])
                    bias_prev = float(bias_1h.shift(1).loc[hour_bucket_start]) if hour_bucket_start in bias_1h.index else np.nan

                    # Forward-fill the KD values to 1h index; then pick the current bucket's KD distance
                    kd_ff = kd_45m_tail.reindex(bias_1h.index, method="ffill")
                    kd_now = float(kd_ff.loc[hour_bucket_start, "kd_distance"]) if hour_bucket_start in kd_ff.index else np.nan
                    allow_trades = (kd_now > KD_DISTANCE_THRESHOLD)

                    # BUY crossover: prev <= threshold AND current > threshold, and KD filter passes
                    crossed_up = (not np.isnan(bias_prev)) and (bias_prev <= BIAS_THRESHOLD) and (bias_now > BIAS_THRESHOLD)

                    # Avoid duplicate beeps for the same 1h candle
                    bucket_ns = hour_bucket_start.value
                    if crossed_up and allow_trades and (bucket_ns != last_alerted_hour_start_ns):
                        safe_beep()
                        print(f"[BUY] {SYMBOL} 1H @ {fmt_both(hour_bucket_start)} | Bias {bias_prev:.3f} → {bias_now:.3f} (> {BIAS_THRESHOLD}) | KDdist={kd_now:.2f} (> {KD_DISTANCE_THRESHOLD})", flush=True)
                        last_alerted_hour_start_ns = bucket_ns

                # Lightweight activity log each 15m update
                print(f"[15m] {fmt_both(idx_15)} | o={o} h={h} l={l} c={c}", flush=True)

        finally:
            pinger_task.cancel()
            heartbeat_task.cancel()


# ============================== Main ==============================

def main():
    # 1) Bootstrap ONLY 15m history (~11 days)
    df_15m = bootstrap_history_15m(BOOTSTRAP_DAYS_15M)

    # 2) Initial resamples & indicator (sanity check)
    df_1h  = build_1h_from_15m(df_15m)
    df_45m = build_45m_from_15m(df_15m)
    kd_45m = compute_kd_45m(df_45m)
    bias_1h = compute_bias_1h(df_1h)

    # Show last few BUY crossovers from history (optional quick check)
    kd_ff_hist = kd_45m.reindex(bias_1h.index, method="ffill")
    prev = bias_1h.shift(1)
    crossed_up = (prev <= BIAS_THRESHOLD) & (bias_1h > BIAS_THRESHOLD)
    allow = kd_ff_hist["kd_distance"] > KD_DISTANCE_THRESHOLD
    buys = (crossed_up & allow).dropna()
    recent_buys = buys[buys].tail(5)
    print("\n[INIT] Recent BUY signals (hist tail):", flush=True)
    if len(recent_buys) == 0:
        print("  (none in bootstrap window with current params)", flush=True)
    else:
        for ts in recent_buys.index:
            print(f"  {fmt_both(ts)} | Bias={bias_1h.loc[ts]:.3f} | KDdist={kd_ff_hist.loc[ts,'kd_distance']:.2f}", flush=True)

    # 3) Start WS loop (15m only) with auto-reconnect wrapper
    print("\n[WS] Connecting to KuCoin WebSocket (15m klines)…", flush=True)
    while True:
        try:
            asyncio.run(kucoin_ws_15m_loop(df_15m))
            # If the loop returns normally, treat as a disconnect and reconnect
            print("[WS] Connection ended unexpectedly — reconnecting in 5s…", flush=True)
            time.sleep(5)
        except KeyboardInterrupt:
            print("\n[EXIT] Interrupted by user.", flush=True)
            break
        except Exception as e:
            print(f"[WS] Loop error: {e} — reconnecting in 5s…", flush=True)
            time.sleep(5)
        # Announce reconnection attempt
        print("[WS] Attempting to reconnect…", flush=True)

        # On successful next loop entry you'll see the standard subscribe line
        # Use that as a "reconnected" indicator:
        # (Nothing needed here; the subscribe print occurs inside kucoin_ws_15m_loop)

if __name__ == "__main__":
    main()
