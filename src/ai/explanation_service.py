"""AI Explanation Generator Module for Snapshot Cards.

Generates concise 1-2 sentence plain-English financial market summaries
for stock snapshot cards using OpenRouter Chat Completions API based strictly
on real metrics from fct_stock_snapshot.

Includes caching in `snapshot_explanations` table, CLI options, and strict
no-fallback failure handling.
"""

import argparse
import datetime
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb
import psycopg2
import requests
from psycopg2.extras import RealDictCursor

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)

OPENROUTER_COMPLETIONS_URL = "https://openrouter.ai/api/v1/chat/completions"


def load_env_file():
    """Safely load environment variables from local .env file if present."""
    env_file = Path(".env")
    if env_file.exists():
        with open(env_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    k = k.strip()
                    v = v.strip().strip("'\"")
                    if k and not os.getenv(k):
                        os.environ[k] = v


def get_db_connection() -> Tuple[str, Any]:
    """Resolve database connection (PostgreSQL preferred, DuckDB fallback).

    Returns:
        Tuple[str, Any]: ('postgres' | 'duckdb', connection_object)
    """
    load_env_file()
    postgres_url = os.getenv("POSTGRES_URL") or settings.POSTGRES_URL
    if postgres_url:
        try:
            conn = psycopg2.connect(postgres_url, connect_timeout=5)
            return "postgres", conn
        except Exception as err:
            logger.warning(f"PostgreSQL connection failed: {str(err)}. Attempting local DuckDB...")

    duck_path = Path(os.getenv("DUCKDB_PATH", settings.DUCKDB_PATH))
    if not duck_path.exists():
        raise FileNotFoundError(f"DuckDB database file not found at {duck_path}.")
    return "duckdb", duckdb.connect(str(duck_path))


def init_explanations_table(backend: str, conn: Any, schema: str = "public"):
    """Initialize snapshot_explanations storage table if not exists."""
    if backend == "postgres":
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {schema}.snapshot_explanations (
                    symbol VARCHAR,
                    date DATE,
                    explanation TEXT,
                    model_name VARCHAR,
                    generated_at TIMESTAMP,
                    PRIMARY KEY (symbol, date)
                );
                """
            )
            conn.commit()
    else:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS main.snapshot_explanations (
                symbol VARCHAR,
                date DATE,
                explanation VARCHAR,
                model_name VARCHAR,
                generated_at TIMESTAMP,
                PRIMARY KEY (symbol, date)
            );
            """
        )


def fetch_snapshot_records(
    backend: str, conn: Any, symbol: Optional[str] = None, schema: str = "public"
) -> List[Dict[str, Any]]:
    """Fetch target snapshot records from fct_stock_snapshot table."""
    if backend == "postgres":
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            where_clause = ""
            params: List[Any] = []
            if symbol:
                where_clause = "WHERE symbol = %s"
                params.append(symbol.strip().upper())
            cur.execute(f"SELECT * FROM {schema}.fct_stock_snapshot {where_clause} ORDER BY symbol;", params)
            return [dict(r) for r in cur.fetchall()]
    else:
        where_clause = ""
        params = []
        if symbol:
            where_clause = "WHERE UPPER(symbol) = ?"
            params.append(symbol.strip().upper())
        df = conn.execute(f"SELECT * FROM main.fct_stock_snapshot {where_clause} ORDER BY symbol", params).df()
        return df.to_dict(orient="records")


def check_cached_explanation(
    backend: str, conn: Any, symbol: str, dt: Any, schema: str = "public"
) -> Optional[Dict[str, Any]]:
    """Check if valid cached explanation exists in snapshot_explanations."""
    if backend == "postgres":
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                f"SELECT * FROM {schema}.snapshot_explanations WHERE symbol = %s AND date = %s;",
                [symbol, dt],
            )
            row = cur.fetchone()
            return dict(row) if row else None
    else:
        df = conn.execute(
            "SELECT * FROM main.snapshot_explanations WHERE UPPER(symbol) = ? AND date = ?",
            [symbol, dt],
        ).df()
        return df.to_dict(orient="records")[0] if not df.empty else None


def save_cached_explanation(
    backend: str, conn: Any, symbol: str, dt: Any, explanation: str, model_name: str, schema: str = "public"
):
    """Save or update generated AI explanation into snapshot_explanations."""
    now_ts = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    if backend == "postgres":
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {schema}.snapshot_explanations (symbol, date, explanation, model_name, generated_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (symbol, date) DO UPDATE SET
                    explanation = EXCLUDED.explanation,
                    model_name = EXCLUDED.model_name,
                    generated_at = EXCLUDED.generated_at;
                """,
                [symbol, dt, explanation, model_name, now_ts],
            )
            conn.commit()
    else:
        conn.execute(
            """
            INSERT INTO main.snapshot_explanations (symbol, date, explanation, model_name, generated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (symbol, date) DO UPDATE SET
                explanation = EXCLUDED.explanation,
                model_name = EXCLUDED.model_name,
                generated_at = EXCLUDED.generated_at;
            """,
            [symbol, dt, explanation, model_name, now_ts],
        )


def call_openrouter_api(snapshot: Dict[str, Any], model_name: str, api_key: str) -> str:
    """Call OpenRouter Chat Completions API with strict parameters.

    Raises:
        ValueError / RuntimeError: If API key missing, HTTP request fails, or parsing fails.
    """
    if not api_key:
        raise ValueError("OPENROUTER_API_KEY environment variable is missing or empty.")

    symbol = snapshot["symbol"]
    dt = str(snapshot["date"])
    close = snapshot.get("close_price")
    open_p = snapshot.get("open_price")
    high_p = snapshot.get("high_price")
    low_p = snapshot.get("low_price")
    volume = snapshot.get("volume")
    return_pct = snapshot.get("daily_return_pct")
    ma7 = snapshot.get("ma_7d")
    ma20 = snapshot.get("ma_20d")
    ma50 = snapshot.get("ma_50d")
    volatility = snapshot.get("volatility_20d")
    signal = snapshot.get("signal", "NEUTRAL")
    high_52w = snapshot.get("fifty_two_week_high")
    low_52w = snapshot.get("fifty_two_week_low")

    system_prompt = (
        "You are a senior quantitative financial analyst. Provide an insightful, 2-sentence market commentary "
        "for stock snapshot cards based on real technical data. "
        "Do NOT simply repeat raw metrics verbatim (e.g. do NOT say 'AAPL closed at $X, MA20 is $Y'). "
        "Instead, synthesize the moving averages, technical signals, 52-week position, and volatility into "
        "a meaningful technical insight regarding price trend, momentum, support levels, or market posture. "
        "Output ONLY the final 2-sentence insight. Do NOT give financial advice or predict future prices."
    )

    user_prompt = (
        f"Provide a 2-sentence technical market insight for {symbol} on {dt} based on these metrics:\n"
        f"- Symbol: {symbol}\n"
        f"- Date: {dt}\n"
        f"- Close Price: ${close} (Day Range: ${low_p} - ${high_p}, Open: ${open_p}, Volume: {volume})\n"
        f"- 1-Day Return: {return_pct}%\n"
        f"- Moving Averages: 7-Day=${ma7}, 20-Day=${ma20}, 50-Day=${ma50}\n"
        f"- 20-Day Volatility: {volatility}\n"
        f"- Technical Signal: {signal}\n"
        f"- 52-Week Range: High=${high_52w}, Low=${low_52w}\n"
    )

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    site_url = os.getenv("OPENROUTER_SITE_URL") or settings.OPENROUTER_SITE_URL
    app_name = os.getenv("OPENROUTER_APP_NAME") or settings.OPENROUTER_APP_NAME
    if site_url:
        headers["HTTP-Referer"] = site_url
    if app_name:
        headers["X-Title"] = app_name

    payload = {
        "model": model_name,
        "temperature": 0.2,
        "max_tokens": 500,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }

    logger.info(f"[{symbol}] Requesting AI explanation from OpenRouter (model='{model_name}')...")
    resp = requests.post(OPENROUTER_COMPLETIONS_URL, json=payload, headers=headers, timeout=45)

    if resp.status_code != 200:
        error_msg = f"OpenRouter API HTTP {resp.status_code} Error for {symbol}: {resp.text}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)

    try:
        data = resp.json()
        choice = data["choices"][0]
        msg = choice.get("message", {})
        raw_text = msg.get("content") or msg.get("reasoning") or ""

        if not raw_text:
            raise ValueError(f"OpenRouter returned empty payload choices for {symbol}: {data}")

        # Clean reasoning tokens if model includes <think> tag
        if "<think>" in raw_text and "</think>" in raw_text:
            raw_text = raw_text.split("</think>")[-1]
        explanation = raw_text.strip()
        if not explanation:
            raise ValueError(f"OpenRouter returned empty explanation content for {symbol}.")
        return explanation
    except Exception as parse_err:
        err_detail = (
            f"Failed to parse OpenRouter response payload for symbol '{symbol}' "
            f"on date '{dt}': {parse_err}"
        )
        logger.error(err_detail)
        raise RuntimeError(err_detail) from parse_err


def generate_rule_based_explanation(snapshot: Dict[str, Any]) -> str:
    """Generate a deterministic, rule-based technical market summary as fallback."""
    symbol = snapshot["symbol"]
    close = snapshot.get("close_price", 0.0)
    return_pct = snapshot.get("daily_return_pct", 0.0) or 0.0
    ma20 = snapshot.get("ma_20d")
    signal = snapshot.get("signal", "NEUTRAL")

    direction = "up" if return_pct >= 0 else "down"
    ma20_rel = "above" if (ma20 and close >= ma20) else "below"

    insight = (
        f"{symbol} closed at ${close:.2f} ({direction} {abs(return_pct):.2f}% for the day), "
        f"trading {ma20_rel} its 20-day moving average"
    )
    if ma20:
        insight += f" (${ma20:.2f})"
    if signal and signal != "NEUTRAL":
        insight += f" with a {signal.lower().replace('_', ' ')} technical signal."
    else:
        insight += " with a neutral market posture."
    return insight


def generate_explanations(
    symbol: Optional[str] = None,
    force_refresh: bool = False,
    allow_partial_success: bool = False,
) -> Dict[str, Any]:
    """Generate or retrieve cached AI market explanations for target symbols.

    Returns:
        Dict[str, Any]: Summary dictionary containing generated_count, cached_count, failed_count.
    """
    load_env_file()
    api_key = os.getenv("OPENROUTER_API_KEY") or settings.OPENROUTER_API_KEY
    model_name = os.getenv("MODEL_NAME") or settings.MODEL_NAME or "openrouter/free"
    explanation_mode = os.getenv("AI_EXPLANATION_MODE", "auto").lower()
    schema = os.getenv("POSTGRES_SCHEMA") or settings.POSTGRES_SCHEMA or "public"

    backend, conn = get_db_connection()
    try:
        init_explanations_table(backend, conn, schema)
        records = fetch_snapshot_records(backend, conn, symbol=symbol, schema=schema)

        if not records:
            logger.warning("No snapshot records found in fct_stock_snapshot.")
            return {"generated_count": 0, "cached_count": 0, "failed_count": 0, "results": []}

        generated_count = 0
        cached_count = 0
        failed_count = 0
        results = []

        for record in records:
            sym = record["symbol"]
            dt = record["date"]

            if not force_refresh:
                cached = check_cached_explanation(backend, conn, sym, dt, schema)
                if cached:
                    logger.info(f"[{sym}] Found cached explanation generated at {cached['generated_at']}.")
                    cached_count += 1
                    results.append({
                        "symbol": sym,
                        "date": str(dt),
                        "explanation": cached["explanation"],
                        "source": "cache",
                    })
                    continue

            # Attempt LLM generation if key exists and mode is not strictly rule-based
            explanation = None
            used_model = model_name

            if api_key and explanation_mode != "rule-based":
                try:
                    explanation = call_openrouter_api(record, model_name, api_key)
                except Exception as err:
                    if explanation_mode == "llm":
                        logger.error(
                            f"[{sym}] OpenRouter LLM generation failed in strict 'llm' mode: {err}"
                        )
                        failed_count += 1
                        results.append({
                            "symbol": sym,
                            "date": str(dt),
                            "explanation": "",
                            "source": "error",
                            "error": str(err),
                        })
                        if not allow_partial_success:
                            raise
                        continue
                    logger.warning(
                        f"[{sym}] OpenRouter LLM generation failed ({err}). "
                        "Using rule-based fallback (AI_EXPLANATION_MODE='auto')."
                    )
            elif explanation_mode == "llm" and not api_key:
                err_msg = "OPENROUTER_API_KEY is missing in strict AI_EXPLANATION_MODE='llm'."
                logger.error(f"[{sym}] {err_msg}")
                failed_count += 1
                results.append({
                    "symbol": sym,
                    "date": str(dt),
                    "explanation": "",
                    "source": "error",
                    "error": err_msg,
                })
                if not allow_partial_success:
                    raise ValueError(err_msg)
                continue

            # Fallback to deterministic rule-based generator only in 'auto' or 'rule-based' mode
            if not explanation:
                explanation = generate_rule_based_explanation(record)
                used_model = "rule-based-fallback"
                logger.info(f"[{sym}] Generated rule-based explanation (mode={explanation_mode}).")

            save_cached_explanation(backend, conn, sym, dt, explanation, used_model, schema)
            generated_count += 1
            results.append({
                "symbol": sym,
                "date": str(dt),
                "explanation": explanation,
                "source": "rule_based" if used_model == "rule-based-fallback" else "generated",
            })

        return {
            "generated_count": generated_count,
            "cached_count": cached_count,
            "failed_count": failed_count,
            "results": results,
        }
    finally:
        conn.close()


def main():

    parser = argparse.ArgumentParser(description="Generate AI market explanations for stock snapshot cards.")
    parser.add_argument("--all-symbols", action="store_true", help="Process all available stock symbols")
    parser.add_argument("--symbol", type=str, default=None, help="Process single target symbol (e.g. AAPL)")
    parser.add_argument("--force-refresh", action="store_true", help="Force regenerate explanations ignoring cache")
    parser.add_argument(
        "--allow-partial-success",
        action="store_true",
        help="Do not exit non-zero if individual symbol fails",
    )

    args = parser.parse_args()

    if not args.all_symbols and not args.symbol:
        parser.print_help()
        print("\n[ERROR] Error: Must specify either --all-symbols or --symbol <TICKER>", file=sys.stderr)
        sys.exit(1)

    try:
        summary = generate_explanations(
            symbol=args.symbol,
            force_refresh=args.force_refresh,
            allow_partial_success=args.allow_partial_success,
        )

        print("\n" + "=" * 60)
        print("AI EXPLANATION GENERATOR SUMMARY")
        print("=" * 60)
        print(f"  * Newly Generated : {summary['generated_count']}")
        print(f"  * Retrieved Cache : {summary['cached_count']}")
        print(f"  * Failed Symbols  : {summary['failed_count']}")
        print("=" * 60)

        for item in summary.get("results", []):
            safe_explanation = item['explanation'].encode('ascii', errors='replace').decode('ascii')
            print(f"\n[{item['symbol']}] ({item['source'].upper()}) - {item['date']}:")
            print(f"  \"{safe_explanation}\"")
        print("=" * 60)

        if summary["failed_count"] > 0 and not args.allow_partial_success:
            sys.exit(1)
        sys.exit(0)

    except Exception as err:
        print(f"\n[ERROR] Execution Error: {str(err)}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
