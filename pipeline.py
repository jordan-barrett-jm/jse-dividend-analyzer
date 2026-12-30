"""
JSE Dividend & Price Pipeline
- Dividends: scraped from JamStockEx per listed company
- Prices:    weekly (Friday) closes from the JSE trade quotes page
Outputs: data/dividends.csv, data/prices.csv, data/refresh_status.json

Scraped rows are merged into the existing files, never written over them, so a
blocked or partial run cannot lose data.
"""
from __future__ import annotations

import asyncio
import aiohttp
import csv
import json
import os
import random
import re
import sys
import time
from aiohttp import ClientTimeout
from bs4 import BeautifulSoup
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

DATA_DIR = Path(__file__).parent / "data"
DATA_DIR.mkdir(exist_ok=True)

DIVIDENDS_CSV = DATA_DIR / "dividends.csv"
PRICES_CSV    = DATA_DIR / "prices.csv"
STATUS_JSON   = DATA_DIR / "refresh_status.json"

DIVIDEND_FIELDS = ["company_name", "symbol", "sector", "market",
                   "record_date", "ex_date", "payment_date",
                   "dividend_amount", "currency", "dividend_amount_jmd"]
PRICE_FIELDS = ["date", "symbol", "price"]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer": "https://www.jamstockex.com/trading/trade-quotes/",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

JSE_MARKETS = [
    ("https://www.jamstockex.com/listings/listed-companies/?market=31", "Main Market"),
    ("https://www.jamstockex.com/listings/listed-companies/?market=22", "Junior Market"),
]

JSE_QUOTES_URL = "https://www.jamstockex.com/trading/trade-quotes/?market=50&date={date}"
PRICE_YEARS_BACK = 5


# ── shared fetch ───────────────────────────────────────────────────────────────

class BlockedError(Exception):
    """The site refused us (bot challenge, 403 or 429). Stop the run; don't retry."""


class RunState:
    """Tracks failures across one pipeline run."""

    def __init__(self):
        self.blocked: str | None = None   # reason, once JSE starts refusing requests
        self.requested = 0
        self.failed: list[str] = []


async def fetch(session: aiohttp.ClientSession, url: str, *, retries: int = 3) -> str | None:
    for attempt in range(1, retries + 1):
        await asyncio.sleep(random.uniform(0.1, 0.4))
        try:
            async with session.get(url, headers=HEADERS, timeout=ClientTimeout(total=25)) as r:
                waf_action = r.headers.get("x-amzn-waf-action")
                if waf_action or r.status in (403, 429):
                    raise BlockedError(f"HTTP {r.status}" + (f", {waf_action}" if waf_action else ""))
                if r.status == 200:
                    return await r.text()
                return None
        except BlockedError:
            raise
        except Exception:
            if attempt < retries:
                await asyncio.sleep(1.2 * attempt + random.random())
    return None


async def fetch_jse(session: aiohttp.ClientSession, url: str, label: str, run: RunState) -> str | None:
    """Fetch a JSE page, recording failures. Once JSE blocks us, sends nothing more."""
    if run.blocked:
        return None
    run.requested += 1
    try:
        html = await fetch(session, url)
    except BlockedError as e:
        run.blocked = run.blocked or f"{label}: {e}"
        return None
    if html is None:
        run.failed.append(label)
    return html


def clean(text: str) -> str:
    return " ".join(text.split()) if isinstance(text, str) else ""


# ── company listings ───────────────────────────────────────────────────────────

def _parse_listings(html: str, market: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    companies = []
    for row in soup.select("tbody tr"):
        cells = row.find_all("td")
        if len(cells) < 2:
            continue
        anchor = cells[0].find("a")
        if not anchor:
            continue
        href = anchor.get("href", "")
        url = f"https://www.jamstockex.com{href}" if href.startswith("/") else href
        symbol = clean(cells[1].get_text())
        if not symbol:
            continue
        sector = clean(cells[4].get_text()) if len(cells) > 4 else ""
        companies.append({
            "company_name": clean(anchor.get_text()),
            "symbol": symbol,
            "sector": sector,
            "market": market,
            "company_url": url,
        })
    return companies


async def get_companies(session: aiohttp.ClientSession, run: RunState, status_cb=None) -> list[dict]:
    companies = []
    for url, market in JSE_MARKETS:
        html = await fetch_jse(session, url, f"{market} listings", run)
        if html:
            batch = _parse_listings(html, market)
            companies.extend(batch)
            if status_cb:
                status_cb(f"Listings: {market} — {len(batch)} companies")
    # Deduplicate by symbol (first occurrence wins)
    seen: set[str] = set()
    unique = [c for c in companies if c["symbol"] not in seen and not seen.add(c["symbol"])]
    return unique


# ── dividends ──────────────────────────────────────────────────────────────────

_CURRENCY_RE = re.compile(r"\b([A-Z]{3})\b")

def _parse_dividend_cell(raw: str) -> tuple[float | None, str]:
    """Return (amount, currency_code) from a raw dividend cell like '\\n TTD 0.5200\\n'."""
    currency = "JMD"
    m = _CURRENCY_RE.search(raw)
    if m:
        currency = m.group(1)
    cleaned = re.sub(r"[^\d.]", " ", raw).split()
    amount = next((float(p) for p in reversed(cleaned) if _is_float(p)), None)
    return amount, currency


def _parse_dividends(html: str, company: dict) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    table = next(
        (t for t in soup.find_all("table")
         if (h := t.find("thead")) and "Record Date" in h.get_text() and "Dividend" in h.get_text()),
        None,
    )
    if not table:
        return []

    rows = []
    for tr in table.find("tbody").find_all("tr"):
        cells = tr.find_all("td")
        if len(cells) < 5:
            continue
        amount, currency = _parse_dividend_cell(cells[4].get_text())
        if amount is None:
            continue
        rows.append({
            "company_name":    company["company_name"],
            "symbol":          company["symbol"],
            "sector":          company["sector"],
            "market":          company["market"],
            "record_date":     clean(cells[0].get_text()),
            "ex_date":         clean(cells[2].get_text()),
            "payment_date":    clean(cells[3].get_text()),
            "dividend_amount": amount,
            "currency":        currency,
        })
    return rows


def _is_float(s: str) -> bool:
    try:
        float(s)
        return True
    except ValueError:
        return False


async def scrape_dividends(
    session: aiohttp.ClientSession,
    companies: list[dict],
    run: RunState,
    status_cb=None,
) -> list[dict]:
    sem = asyncio.Semaphore(8)
    all_dividends: list[dict] = []

    async def worker(company):
        async with sem:
            html = await fetch_jse(session, company["company_url"], company["symbol"], run)
        if html:
            divs = _parse_dividends(html, company)
            all_dividends.extend(divs)
            if status_cb and divs:
                status_cb(f"Dividends: {company['symbol']} ({len(divs)})")

    await asyncio.gather(*(worker(c) for c in companies))
    return all_dividends


def _dividend_date(row: dict) -> str:
    return row["record_date"] or row["payment_date"] or row["ex_date"]


def merge_dividends(existing: list[dict], scraped: list[dict]) -> list[dict]:
    """Merge a scrape into what we already have.

    JSE only lists recent years, so for each scraped company the new rows replace
    ours from the oldest listed date onwards (picking up corrections) and anything
    older is kept. Companies missing from the scrape are left untouched.
    """
    scraped = [r for r in scraped if _dividend_date(r)]
    oldest: dict[str, str] = {}
    for r in scraped:
        d = _dividend_date(r)
        oldest[r["symbol"]] = min(d, oldest.get(r["symbol"], d))
    kept = [r for r in existing
            if r["symbol"] not in oldest or _dividend_date(r) < oldest[r["symbol"]]]
    merged = kept + scraped
    # Newest first within a symbol: app.py takes company metadata from the first row
    merged.sort(key=_dividend_date, reverse=True)
    merged.sort(key=lambda r: r["symbol"])
    return merged


# ── prices (JSE trade quotes) ──────────────────────────────────────────────────

def _parse_trade_quotes(html: str, trade_date: str) -> list[dict]:
    """Extract (symbol, closing_price) from a JSE trade quotes page."""
    soup = BeautifulSoup(html, "html.parser")
    rows = []
    seen: set[str] = set()
    for table in soup.find_all("table"):
        head = table.find("thead")
        if not head:
            continue
        headers = [th.get_text(strip=True) for th in head.find_all("th")]
        if "Symbol" not in headers or not any("ClosingPrice" in h for h in headers):
            continue
        sym_idx = headers.index("Symbol")
        price_idx = next(i for i, h in enumerate(headers) if "ClosingPrice" in h)
        for tr in table.select("tbody tr"):
            cells = tr.find_all("td")
            if len(cells) <= max(sym_idx, price_idx):
                continue
            symbol = cells[sym_idx].get_text(strip=True)
            if not symbol or symbol in seen:
                continue
            price_txt = cells[price_idx].get_text(strip=True).replace(",", "")
            try:
                price = float(price_txt)
                if price > 0:
                    rows.append({"date": trade_date, "symbol": symbol, "price": price})
                    seen.add(symbol)
            except ValueError:
                pass
    return rows


async def scrape_prices(
    session: aiohttp.ClientSession,
    run: RunState,
    status_cb=None,
    force: bool = False,
) -> list[dict]:
    # Existing rows are always kept; force only means every date is fetched again
    existing = [
        {"date": r["date"], "symbol": r["symbol"], "price": float(r["price"])}
        for r in _read_csv(PRICES_CSV)
    ]
    cached_dates: set[str] = set() if force else {r["date"] for r in existing}
    if existing:
        if status_cb:
            status_cb(f"Prices cache: {len(existing)} rows across {len(cached_dates)} dates loaded")

    # One Friday per week for the past PRICE_YEARS_BACK years
    today = date.today()
    start = today - timedelta(days=365 * PRICE_YEARS_BACK)
    # Roll start back to the nearest Friday
    start -= timedelta(days=(start.weekday() - 4) % 7)
    all_dates = []
    d = start
    while d <= today:
        all_dates.append(d.isoformat())
        d += timedelta(weeks=1)

    to_fetch = [d for d in all_dates if d not in cached_dates]
    if status_cb:
        status_cb(
            f"Prices: {len(cached_dates)} dates cached, "
            f"fetching {len(to_fetch)} missing trading days from JSE"
        )

    sem = asyncio.Semaphore(3)   # stay polite — JSE blocks aggressive scrapers
    lock = asyncio.Lock()
    new_rows: list[dict] = []
    completed = 0
    found = 0

    async def fetch_date(trade_date: str):
        nonlocal completed, found
        url = JSE_QUOTES_URL.format(date=trade_date)
        async with sem:
            await asyncio.sleep(random.uniform(0.4, 0.9))  # extra courtesy delay
            html = await fetch_jse(session, url, f"prices {trade_date}", run)
        async with lock:
            completed += 1
            if html:
                rows = _parse_trade_quotes(html, trade_date)
                if rows:
                    found += 1
                    new_rows.extend(rows)
                    if status_cb:
                        status_cb(
                            f"Prices: {trade_date} ✓ ({len(rows)} symbols) "
                            f"[{completed}/{len(to_fetch)}, {found} trading days found]"
                        )
                    return
            if status_cb and completed % 20 == 0:
                status_cb(f"Prices: {completed}/{len(to_fetch)} checked, {found} trading days found")

    await asyncio.gather(*(fetch_date(d) for d in to_fetch))

    if status_cb:
        status_cb(f"Prices: {len(new_rows)} new rows from {found} trading days")

    # Merge + deduplicate (freshly fetched rows win)
    seen_keys: set[tuple] = set()
    merged: list[dict] = []
    for r in new_rows + existing:
        key = (r["date"], r["symbol"])
        if key not in seen_keys:
            seen_keys.add(key)
            merged.append(r)

    merged.sort(key=lambda x: x["date"])
    return merged


# ── pipeline entry point ───────────────────────────────────────────────────────

async def fetch_fx_rates(session: aiohttp.ClientSession) -> dict[str, float]:
    """Fetch today's rates relative to JMD from open.er-api.com.
    Returns dict where rates[CCY] = units of CCY per 1 JMD."""
    try:
        text = await fetch(session, "https://open.er-api.com/v6/latest/JMD")
        if text:
            data = json.loads(text)
            return data.get("rates", {})
    except Exception:
        pass
    return {}


def apply_jmd(rows: list[dict], rates: dict[str, float]) -> set[str]:
    """Set dividend_amount_jmd on every row. Returns currencies we couldn't convert.

    If today's rate is unavailable, fall back to the row's previous conversion, then
    to the rate implied by other rows. Never treats a foreign amount as JMD.
    """
    implied: dict[str, float] = {}
    for r in rows:
        if r.get("dividend_amount_jmd") and r["dividend_amount"]:
            implied.setdefault(r["currency"], r["dividend_amount_jmd"] / r["dividend_amount"])

    missing: set[str] = set()
    for r in rows:
        amount, currency = r["dividend_amount"], r["currency"]
        if currency == "JMD":
            r["dividend_amount_jmd"] = amount
        elif rates.get(currency):
            # rates[CCY] = CCY per 1 JMD
            r["dividend_amount_jmd"] = round(amount / rates[currency], 6)
        elif r.get("dividend_amount_jmd"):
            pass
        elif currency in implied:
            r["dividend_amount_jmd"] = round(amount * implied[currency], 6)
        else:
            missing.add(currency)
    return missing


# ── files ──────────────────────────────────────────────────────────────────────

def _read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _write_atomic(path: Path, write) -> None:
    """Write to a temp file then swap it in, so a crash can't leave a half-written file."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        write(f)
    os.replace(tmp, path)


def _write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    def write(f):
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    _write_atomic(path, write)


def load_dividends() -> list[dict]:
    rows = _read_csv(DIVIDENDS_CSV)
    for r in rows:
        r["dividend_amount"] = float(r["dividend_amount"])
        r["currency"] = r.get("currency") or "JMD"
        jmd = r.get("dividend_amount_jmd")
        r["dividend_amount_jmd"] = float(jmd) if jmd else None
    return rows


def load_status() -> dict:
    try:
        return json.loads(STATUS_JSON.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


def save_status(error: str | None) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    status = {
        "last_attempt": now,
        "ok": error is None,
        "error": error,
        "last_success": now if error is None else load_status().get("last_success"),
    }
    _write_atomic(STATUS_JSON, lambda f: json.dump(status, f, indent=2))


# ── entry point ────────────────────────────────────────────────────────────────

async def run_pipeline(status_cb=None, force: bool = False) -> dict:
    """Refresh the data files. Check result["ok"]: a failed run keeps existing data."""
    try:
        result = await _run(status_cb, force)
    except Exception as e:
        save_status(f"{type(e).__name__}: {e}")
        raise
    save_status(result["error"])
    return result


async def _run(status_cb, force: bool) -> dict:
    log = status_cb or (lambda msg: None)
    started = time.time()
    log(f"Pipeline started {'(force re-scrape)' if force else '(incremental)'}")

    run = RunState()
    existing = load_dividends()
    scraped: list[dict] = []
    prices: list[dict] = []
    fx_rates: dict[str, float] = {}

    async with aiohttp.ClientSession() as session:
        # Listings first — the dividend scraper needs the company list
        companies = await get_companies(session, run, status_cb)
        if companies and not run.blocked:
            scraped, prices, fx_rates = await asyncio.gather(
                scrape_dividends(session, companies, run, status_cb),
                scrape_prices(session, run, status_cb, force=force),
                fetch_fx_rates(session),
            )

    dividends = existing
    unconverted: set[str] = set()
    if scraped:
        dividends = merge_dividends(existing, scraped)
        unconverted = apply_jmd(dividends, fx_rates)
        _write_csv(DIVIDENDS_CSV, DIVIDEND_FIELDS, dividends)
    if prices:
        _write_csv(PRICES_CSV, PRICE_FIELDS, prices)

    scraped_symbols = {r["symbol"] for r in scraped}
    known_symbols = {r["symbol"] for r in existing}
    problems = []
    if run.blocked:
        problems.append(f"JSE is blocking automated requests ({run.blocked})")
    elif not companies:
        problems.append("no companies found in the JSE listings")
    else:
        if len(run.failed) > 0.1 * run.requested:
            problems.append(f"{len(run.failed)} of {run.requested} pages failed to load")
        if not scraped or len(scraped_symbols) < 0.5 * len(known_symbols):
            problems.append(f"only {len(scraped_symbols)} companies returned dividends")
    if unconverted:
        problems.append(f"no exchange rate for {', '.join(sorted(unconverted))}")

    if run.failed:
        log(f"Pages that failed to load: {', '.join(run.failed)}")
    error = "; ".join(problems) or None
    elapsed = time.time() - started
    log(f"{'FAILED: ' + error + '. Existing data kept' if error else 'Done'}: "
        f"{len(dividends)} dividend records ({len(scraped_symbols)} companies refreshed), "
        f"{len(prices)} price rows in {elapsed:.1f}s")
    return {"ok": error is None, "error": error, "dividends": len(dividends),
            "companies_refreshed": len(scraped_symbols), "prices": len(prices), "elapsed": elapsed}


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run_pipeline(print))["ok"] else 1)
