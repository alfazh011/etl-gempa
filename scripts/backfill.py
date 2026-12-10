"""Kirim data historis USGS sebagai banyak task paralel (satu task per potongan waktu).

Contoh:
  docker compose exec worker-extract python -m scripts.backfill --years 2 --chunk-days 14
"""
import argparse
from datetime import date, timedelta


def make_chunks(years, chunk_days):
    end = date.today() + timedelta(days=1)
    start = end - timedelta(days=int(365 * years))
    out, cur = [], start
    while cur < end:
        nxt = min(cur + timedelta(days=chunk_days), end)
        out.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", type=float, default=2)
    ap.add_argument("--chunk-days", type=int, default=14)
    args = ap.parse_args()

    from app.tasks import extract_usgs

    chunks = make_chunks(args.years, args.chunk_days)
    for s, e in chunks:
        extract_usgs.delay(s, e)
    print(f"{len(chunks)} task extract dikirim ke queue. Pantau di Flower (http://localhost:5555).")
