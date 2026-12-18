import contextlib

import psycopg2
from psycopg2.extras import execute_values

from .config import DATABASE_URL


@contextlib.contextmanager
def get_conn():
    conn = psycopg2.connect(DATABASE_URL)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def insert_reports(records):
    """Bulk insert idempoten. Return jumlah baris yang benar-benar baru."""
    if not records:
        return 0
    rows = [(r["source"], r["source_event_id"], r["time_utc"], r["lat"], r["lon"], r["depth_km"], r["magnitude"], r.get("place"), r["severity"]) for r in records]
    sql = ("INSERT INTO event_reports (source, source_event_id, time_utc, lat, lon, depth_km, "
            "magnitude, place, severity) VALUES %s "
            "ON CONFLICT (source, source_event_id) DO UPDATE SET "
            "time_utc = EXCLUDED.time_utc, lat = EXCLUDED.lat, lon = EXCLUDED.lon, "
            "depth_km = EXCLUDED.depth_km, magnitude = EXCLUDED.magnitude, "
            "place = EXCLUDED.place, severity = EXCLUDED.severity "
            "WHERE event_reports.magnitude IS DISTINCT FROM EXCLUDED.magnitude "
            "OR event_reports.lat IS DISTINCT FROM EXCLUDED.lat "
            "OR event_reports.lon IS DISTINCT FROM EXCLUDED.lon "
            "OR event_reports.depth_km IS DISTINCT FROM EXCLUDED.depth_km "
            "RETURNING id")
    with get_conn() as conn, conn.cursor() as cur:
        inserted = execute_values(cur, sql, rows, page_size=1000, fetch=True)
    return len(inserted)


def insert_news(articles):
    if not articles:
        return 0
    rows = [(a["url"], a["title"], a["summary"], a["published_at"], a["source_feed"], a["keywords"], a["locations"]) for a in articles]
    sql = ("INSERT INTO news_articles (url, title, summary, published_at, source_feed, keywords, locations) "
            "VALUES %s ON CONFLICT (url) DO NOTHING RETURNING id")
    with get_conn() as conn, conn.cursor() as cur:
        inserted = execute_values(cur, sql, rows, page_size=1000, fetch=True)
    return len(inserted)