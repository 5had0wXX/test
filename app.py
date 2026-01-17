import asyncio
import csv
import datetime as dt
import hashlib
import json
import math
import os
import sqlite3
import time
import urllib.parse
from pathlib import Path

import feedparser
import httpx
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "untouch.db"
DATA_DIR = BASE_DIR / "data"
DATA_PATH = DATA_DIR / "ct_parcels.csv"
CACHE_DIR = BASE_DIR / "cache"

DATA_DOWNLOAD_URL = (
    "https://data.ct.gov/api/views/5mzw-sjtu/rows.csv?accessType=DOWNLOAD"
)
WARN_PAGE_URL = (
    "https://portal.ct.gov/DOL/Business-Services/Workforce-Development/"
    "Trade-Act/Worker-Adjustment-and-Retraining-Notification-Act-WARN-Notices"
)

RATE_LIMIT_SECONDS = 1.0

app = FastAPI(title="Untouch CT P3 Finder")

refresh_status = {
    "state": "idle",
    "last_refresh": None,
    "runtime_seconds": None,
    "candidate_count": 0,
    "signal_count": 0,
    "score_count": 0,
    "error": None,
}

rate_lock = asyncio.Lock()
last_request_time = 0.0


@app.get("/", response_class=HTMLResponse)
def index():
    return FileResponse(BASE_DIR / "index.html")


app.mount("/static", StaticFiles(directory=BASE_DIR), name="static")


def ensure_dirs():
    DATA_DIR.mkdir(exist_ok=True)
    CACHE_DIR.mkdir(exist_ok=True)


def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS candidates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT,
                lat REAL,
                lon REAL,
                address TEXT,
                town TEXT,
                county TEXT,
                acres REAL,
                bldg_sqft REAL,
                land_use TEXT,
                owner TEXT,
                source TEXT,
                created_at TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signals (
                candidate_id INTEGER,
                signal_type TEXT,
                signal_value TEXT,
                url TEXT,
                observed_at TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS scores (
                candidate_id INTEGER,
                score_total REAL,
                score_breakdown_json TEXT,
                updated_at TEXT
            )
            """
        )
        conn.commit()


def normalize_text(value):
    if not value:
        return ""
    return "".join(ch for ch in value.lower().strip() if ch.isalnum() or ch.isspace())


def parse_float(value):
    if value is None:
        return None
    try:
        return float(str(value).replace(",", "").strip())
    except ValueError:
        return None


def row_value(row, keys):
    for key in keys:
        if key in row and row[key].strip():
            return row[key].strip()
    return None


def load_dataset():
    if not DATA_PATH.exists():
        return []
    with DATA_PATH.open("r", encoding="utf-8", errors="ignore") as handle:
        reader = csv.DictReader(handle)
        return list(reader)


def download_dataset():
    ensure_dirs()
    with httpx.stream("GET", DATA_DOWNLOAD_URL, timeout=120) as response:
        response.raise_for_status()
        with DATA_PATH.open("wb") as handle:
            for chunk in response.iter_bytes():
                handle.write(chunk)


def land_use_allowed(land_use):
    if not land_use:
        return False
    text = land_use.lower()
    allowed = [
        "commercial",
        "industrial",
        "warehouse",
        "manufact",
        "institution",
        "school",
        "hospital",
        "public",
        "government",
    ]
    blocked = [
        "residential",
        "single family",
        "multi-family",
        "apartment",
        "condo",
        "restaurant",
        "retail",
        "storefront",
        "mall",
        "bank",
        "gas",
        "auto",
        "church",
        "hotel",
        "motel",
    ]
    if any(word in text for word in blocked):
        return False
    return any(word in text for word in allowed)


def haversine_miles(lat1, lon1, lat2, lon2):
    r = 3958.8
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    )
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def cache_path_for(url):
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return CACHE_DIR / f"{digest}.json"


def get_cached(url, ttl_seconds=86400):
    path = cache_path_for(url)
    if not path.exists():
        return None
    age = time.time() - path.stat().st_mtime
    if age > ttl_seconds:
        return None
    return path.read_text(encoding="utf-8")


def set_cached(url, content):
    path = cache_path_for(url)
    path.write_text(content, encoding="utf-8")


async def rate_limited_get(url, ttl_seconds=86400):
    cached = get_cached(url, ttl_seconds=ttl_seconds)
    if cached is not None:
        return cached
    async with rate_lock:
        global last_request_time
        elapsed = time.time() - last_request_time
        if elapsed < RATE_LIMIT_SECONDS:
            await asyncio.sleep(RATE_LIMIT_SECONDS - elapsed)
        async with httpx.AsyncClient(timeout=20) as client:
            response = await client.get(url)
            response.raise_for_status()
            last_request_time = time.time()
            text = response.text
            set_cached(url, text)
            return text


def upsert_candidates(candidates):
    now = dt.datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM candidates")
        conn.execute("DELETE FROM signals")
        conn.execute("DELETE FROM scores")
        for candidate in candidates:
            conn.execute(
                """
                INSERT INTO candidates
                (name, lat, lon, address, town, county, acres, bldg_sqft, land_use, owner, source, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    candidate["name"],
                    candidate["lat"],
                    candidate["lon"],
                    candidate["address"],
                    candidate["town"],
                    candidate["county"],
                    candidate["acres"],
                    candidate["bldg_sqft"],
                    candidate["land_use"],
                    candidate["owner"],
                    candidate["source"],
                    now,
                ),
            )
        conn.commit()


def insert_signals(signals):
    now = dt.datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        for signal in signals:
            conn.execute(
                """
                INSERT INTO signals (candidate_id, signal_type, signal_value, url, observed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    signal["candidate_id"],
                    signal["signal_type"],
                    signal["signal_value"],
                    signal.get("url"),
                    now,
                ),
            )
        conn.commit()


def insert_scores(scores):
    now = dt.datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        for score in scores:
            conn.execute(
                """
                INSERT INTO scores (candidate_id, score_total, score_breakdown_json, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (
                    score["candidate_id"],
                    score["score_total"],
                    json.dumps(score["score_breakdown"]),
                    now,
                ),
            )
        conn.commit()


def build_candidate_universe(min_acres=10, min_bldg_sqft=50000):
    rows = load_dataset()
    candidates = []
    seen = set()
    for row in rows:
        lat = parse_float(
            row_value(row, ["lat", "latitude", "LATITUDE", "Y_COORD"])
        )
        lon = parse_float(
            row_value(row, ["lon", "longitude", "LONGITUDE", "X_COORD"])
        )
        if lat is None or lon is None:
            continue
        acres = parse_float(row_value(row, ["acres", "ACRES", "calc_acres"]))
        bldg_sqft = parse_float(
            row_value(row, ["bldg_sqft", "BLDG_SQFT", "building_sqft", "SQFT"])
        )
        land_use = row_value(
            row, ["land_use", "LAND_USE", "use_desc", "LAND_USE_DESC", "use"]
        )
        if not land_use_allowed(land_use):
            continue
        if acres is not None and acres < min_acres:
            continue
        if bldg_sqft is not None and bldg_sqft < min_bldg_sqft:
            continue
        address = row_value(
            row,
            [
                "address",
                "site_address",
                "SITE_ADDR",
                "PROPERTY_ADDRESS",
                "addr",
            ],
        )
        town = row_value(row, ["town", "municipality", "TOWN", "CITY"])
        name = row_value(row, ["site_name", "property_name", "NAME"]) or address
        owner = row_value(row, ["owner", "OWNER", "owner_name"])
        county = row_value(row, ["county", "COUNTY"])
        key = normalize_text(f"{name}-{address}-{town}")
        if key in seen:
            continue
        seen.add(key)
        candidates.append(
            {
                "name": name,
                "lat": lat,
                "lon": lon,
                "address": address,
                "town": town,
                "county": county,
                "acres": acres,
                "bldg_sqft": bldg_sqft,
                "land_use": land_use,
                "owner": owner,
                "source": "CT Parcel Dataset",
            }
        )
    return candidates


async def fetch_warn_page():
    return await rate_limited_get(WARN_PAGE_URL, ttl_seconds=86400)


def build_news_query(query):
    params = urllib.parse.urlencode({"q": query, "hl": "en-US", "gl": "US"})
    return f"https://news.google.com/rss/search?{params}"


async def search_news(query):
    url = build_news_query(query)
    xml = await rate_limited_get(url, ttl_seconds=43200)
    feed = feedparser.parse(xml)
    results = []
    for entry in feed.entries[:5]:
        results.append({"title": entry.title, "link": entry.link})
    return results


async def enrich_candidates():
    signals = []
    scores = []
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT id, name, town, address FROM candidates"
        ).fetchall()
    warn_text = await fetch_warn_page()
    for row in rows:
        candidate_id, name, town, address = row
        breakdown = {
            "news": {"count": 0, "points": 0},
            "warn": {"count": 0, "points": 0},
            "foreclosure": {"count": 0, "points": 0},
        }
        query_base = f"\"{name}\" {town} Connecticut"
        news_results = await search_news(query_base)
        for result in news_results:
            signals.append(
                {
                    "candidate_id": candidate_id,
                    "signal_type": "news",
                    "signal_value": result["title"],
                    "url": result["link"],
                }
            )
            breakdown["news"]["count"] += 1
        if name and name.lower() in warn_text.lower():
            signals.append(
                {
                    "candidate_id": candidate_id,
                    "signal_type": "warn_notice",
                    "signal_value": "Mentioned on CT WARN notices page",
                    "url": WARN_PAGE_URL,
                }
            )
            breakdown["warn"]["count"] += 1
        foreclosure_query = f"{name} {town} foreclosure OR \"tax sale\""
        foreclosure_results = await search_news(foreclosure_query)
        for result in foreclosure_results:
            signals.append(
                {
                    "candidate_id": candidate_id,
                    "signal_type": "foreclosure",
                    "signal_value": result["title"],
                    "url": result["link"],
                }
            )
            breakdown["foreclosure"]["count"] += 1
        breakdown["news"]["points"] = breakdown["news"]["count"] * 10
        breakdown["warn"]["points"] = breakdown["warn"]["count"] * 20
        breakdown["foreclosure"]["points"] = breakdown["foreclosure"]["count"] * 15
        score_total = sum(item["points"] for item in breakdown.values())
        scores.append(
            {
                "candidate_id": candidate_id,
                "score_total": score_total,
                "score_breakdown": breakdown,
            }
        )
    return signals, scores


async def run_refresh(min_acres=10, min_bldg_sqft=50000):
    refresh_status.update({"state": "running", "error": None})
    started = time.time()
    try:
        ensure_dirs()
        if not DATA_PATH.exists():
            download_dataset()
        candidates = build_candidate_universe(
            min_acres=min_acres, min_bldg_sqft=min_bldg_sqft
        )
        upsert_candidates(candidates)
        signals, scores = await enrich_candidates()
        insert_signals(signals)
        insert_scores(scores)
        refresh_status.update(
            {
                "state": "idle",
                "last_refresh": dt.datetime.utcnow().isoformat(),
                "runtime_seconds": round(time.time() - started, 2),
                "candidate_count": len(candidates),
                "signal_count": len(signals),
                "score_count": len(scores),
            }
        )
    except Exception as exc:
        refresh_status.update(
            {
                "state": "error",
                "error": str(exc),
                "runtime_seconds": round(time.time() - started, 2),
            }
        )


@app.on_event("startup")
async def startup_event():
    ensure_dirs()
    init_db()


@app.get("/api/status")
def api_status():
    return JSONResponse(refresh_status)


@app.post("/api/refresh")
async def api_refresh(background_tasks: BackgroundTasks):
    if refresh_status["state"] == "running":
        raise HTTPException(status_code=409, detail="Refresh already running")
    background_tasks.add_task(run_refresh)
    return {"status": "started"}


@app.get("/api/search")
def api_search(
    lat: float = Query(...),
    lon: float = Query(...),
    radius_miles: float = Query(25),
    min_acres: float = Query(10),
    min_bldg_sqft: float = Query(50000),
    min_score: float = Query(0),
):
    with sqlite3.connect(DB_PATH) as conn:
        candidates = conn.execute(
            """
            SELECT c.id, c.name, c.lat, c.lon, c.address, c.town, c.county,
                   c.acres, c.bldg_sqft, c.land_use, c.owner,
                   s.score_total
            FROM candidates c
            JOIN scores s ON s.candidate_id = c.id
            """
        ).fetchall()
    results = []
    for row in candidates:
        (
            candidate_id,
            name,
            c_lat,
            c_lon,
            address,
            town,
            county,
            acres,
            bldg_sqft,
            land_use,
            owner,
            score_total,
        ) = row
        if acres is not None and acres < min_acres:
            continue
        if bldg_sqft is not None and bldg_sqft < min_bldg_sqft:
            continue
        if score_total < min_score:
            continue
        distance = haversine_miles(lat, lon, c_lat, c_lon)
        if distance > radius_miles:
            continue
        with sqlite3.connect(DB_PATH) as conn:
            signal_count = conn.execute(
                "SELECT COUNT(*) FROM signals WHERE candidate_id = ?",
                (candidate_id,),
            ).fetchone()[0]
        if signal_count < 2:
            continue
        results.append(
            {
                "id": candidate_id,
                "name": name,
                "lat": c_lat,
                "lon": c_lon,
                "address": address,
                "town": town,
                "county": county,
                "acres": acres,
                "bldg_sqft": bldg_sqft,
                "land_use": land_use,
                "owner": owner,
                "score_total": score_total,
                "distance_miles": round(distance, 2),
            }
        )
    results.sort(key=lambda item: item["score_total"], reverse=True)
    return {"results": results}


@app.get("/api/candidate/{candidate_id}")
def api_candidate(candidate_id: int):
    with sqlite3.connect(DB_PATH) as conn:
        candidate = conn.execute(
            """
            SELECT id, name, lat, lon, address, town, county, acres, bldg_sqft,
                   land_use, owner, source, created_at
            FROM candidates WHERE id = ?
            """,
            (candidate_id,),
        ).fetchone()
        if not candidate:
            raise HTTPException(status_code=404, detail="Not found")
        signals = conn.execute(
            """
            SELECT signal_type, signal_value, url, observed_at
            FROM signals WHERE candidate_id = ?
            """,
            (candidate_id,),
        ).fetchall()
        score = conn.execute(
            """
            SELECT score_total, score_breakdown_json, updated_at
            FROM scores WHERE candidate_id = ?
            """,
            (candidate_id,),
        ).fetchone()
    signal_payload = [
        {
            "signal_type": item[0],
            "signal_value": item[1],
            "url": item[2],
            "observed_at": item[3],
        }
        for item in signals
    ]
    score_payload = None
    if score:
        score_payload = {
            "score_total": score[0],
            "score_breakdown": json.loads(score[1]),
            "updated_at": score[2],
        }
    return {
        "candidate": {
            "id": candidate[0],
            "name": candidate[1],
            "lat": candidate[2],
            "lon": candidate[3],
            "address": candidate[4],
            "town": candidate[5],
            "county": candidate[6],
            "acres": candidate[7],
            "bldg_sqft": candidate[8],
            "land_use": candidate[9],
            "owner": candidate[10],
            "source": candidate[11],
            "created_at": candidate[12],
        },
        "signals": signal_payload,
        "score": score_payload,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=False)
