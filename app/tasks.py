"""Extract + Transform (tanpa database). Hasil transform dicetak di log dan ditulis ke data/*.jsonl"""
import json
import os
from datetime import date, timedelta

import requests

from . import config as C
from . import logic as L
from .celery_app import app

# import database for load stage
from .db import insert_news, insert_reports

RETRY = dict(autoretry_for=(requests.RequestException,), retry_backoff=True, retry_kwargs={"max_retries": 3})
OUT_DIR = os.getenv("OUT_DIR", "/app/data")


def _dump(name, records):
    """Tambahkan hasil transform ke berkas JSON Lines agar bisa diperiksa."""
    try:
        os.makedirs(OUT_DIR, exist_ok=True)
        with open(os.path.join(OUT_DIR, f"{name}.jsonl"), "a", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    except OSError as exc:
        print(f"[dump] gagal menulis {name}: {exc}")


# ============================ EXTRACT ============================
@app.task(name="etl.extract_usgs", bind=True, **RETRY)
def extract_usgs(self, start=None, end=None):
    if not start or not end:
        end_d = date.today() + timedelta(days=1)
        start, end = (end_d - timedelta(days=C.USGS_LOOKBACK_DAYS + 1)).isoformat(), end_d.isoformat()
    rows = L.fetch_usgs(start, end, C.USGS_MIN_MAG)
    for batch in L.batched(rows, C.BATCH_SIZE):
        transform_quake.delay("usgs", batch)
    print(f"[extract_usgs] {start}..{end}: {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_bmkg_json", bind=True, **RETRY)
def extract_bmkg_json(self):
    rows = L.fetch_bmkg_json(C.BMKG_JSON_URL)
    if rows:
        transform_quake.delay("bmkg", rows)
    print(f"[extract_bmkg_json] {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_bmkg_xml", bind=True, **RETRY)
def extract_bmkg_xml(self):
    rows = L.fetch_bmkg_xml(C.BMKG_XML_URL)
    if rows:
        transform_quake.delay("bmkg", rows)
    print(f"[extract_bmkg_xml] {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_news")
def extract_news():
    total = 0
    for url in C.NEWS_RSS_URLS:
        try:
            items = L.fetch_rss(url)
        except Exception as exc:
            print(f"[extract_news] {url}: {exc}")
            continue
        total += len(items)
        for batch in L.batched(items, C.BATCH_SIZE):
            transform_news.delay(batch)
    print(f"[extract_news] total {total} item")
    return total


# ============================ TRANSFORM ============================
@app.task(name="etl.transform_quake")
def transform_quake(source, rows):
    valid, rejected = L.normalize_quakes(source, rows)
    print(f"[transform_quake] {source}: masuk={len(rows)} valid={len(valid)} ditolak={rejected}")
    if valid:
        print("[transform_quake] contoh:", json.dumps(valid[0], ensure_ascii=False))
        _dump("quake", valid)
        load_quake.delay(valid)
    return {"valid": len(valid), "rejected": rejected}


@app.task(name="etl.transform_news")
def transform_news(items):
    valid, skipped = L.normalize_news_items(items)
    print(f"[transform_news] masuk={len(items)} terkait_gempa={len(valid)} dilewati={skipped}")
    if valid:
        print("[transform_news] contoh:", json.dumps(valid[0], ensure_ascii=False))
        _dump("news", valid)
        load_news.delay(valid)
    return {"valid": len(valid), "skipped": skipped}

# ============================ LOAD ============================
@app.task(name="etl.load_quake", bind=True, autoretry_for=(Exception,), retry_backoff=True, retry_kwargs={"max_retries": 3})
def load_quake(self, records):
    inserted = insert_reports(records)
    print(f"[load_quake] masuk={len(records)} baru_tersimpan={inserted} duplikat={len(records) - inserted}")
    return inserted


@app.task(name="etl.load_news", bind=True, autoretry_for=(Exception,), retry_backoff=True, retry_kwargs={"max_retries": 3})
def load_news(self, articles):
    inserted = insert_news(articles)
    print(f"[load_news] masuk={len(articles)} baru_tersimpan={inserted} duplikat={len(articles) - inserted}")
    return inserted