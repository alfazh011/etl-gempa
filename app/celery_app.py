"""Konfigurasi Celery: topic exchange, binding queue, routing task, dan jadwal periodik."""
from celery import Celery
from kombu import Exchange, Queue

from . import config as C

app = Celery("etl_gempa", broker=C.BROKER_URL, include=["app.tasks"])

# ---- Exchange & binding (syarat soal: binding / route / topic exchange) ----
etl = Exchange("etl.topic", type="topic", durable=True)

app.conf.task_queues = (
    Queue("q.extract.csv", etl, routing_key="extract.*.csv"),
    Queue("q.extract.json", etl, routing_key="extract.*.json"),
    Queue("q.extract.xml", etl, routing_key="extract.*.xml"),
    Queue("q.transform", etl, routing_key="transform.#"),
    Queue("q.load", etl, routing_key="load.#"),
    Queue("q.match", etl, routing_key="match.#"),
)

# ---- Route: nama task -> queue + routing key ----
app.conf.task_routes = {
    "etl.extract_usgs": {"queue": "q.extract.csv", "routing_key": "extract.usgs.csv"},
    "etl.extract_bmkg_json": {"queue": "q.extract.json", "routing_key": "extract.bmkg.json"},
    "etl.extract_bmkg_xml": {"queue": "q.extract.xml", "routing_key": "extract.bmkg.xml"},
    "etl.extract_news": {"queue": "q.extract.xml", "routing_key": "extract.news.xml"},
    "etl.transform_quake": {"queue": "q.transform", "routing_key": "transform.quake"},
    "etl.transform_news": {"queue": "q.transform", "routing_key": "transform.news"},
    "etl.load_quake": {"queue": "q.load", "routing_key": "load.quake"},
    "etl.load_news": {"queue": "q.load", "routing_key": "load.news"},
    "etl.match_events": {"queue": "q.match", "routing_key": "match.events"},
}

app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_ignore_result=True,           # hasil dicatat di tabel job_logs
    task_acks_late=True,               # pesan baru di-ack setelah task selesai
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,      # distribusi beban adil antar worker
    broker_connection_retry_on_startup=True,
    worker_send_task_events=True,
    task_send_sent_event=True,
)

# ---- Extract periodik (simulasi data masuk berkala) ----
app.conf.beat_schedule = {
    "usgs-recent": {"task": "etl.extract_usgs", "schedule": C.BEAT_USGS_SEC},
    "bmkg-json": {"task": "etl.extract_bmkg_json", "schedule": C.BEAT_BMKG_SEC},
    "bmkg-xml": {"task": "etl.extract_bmkg_xml", "schedule": C.BEAT_BMKG_SEC},
    "news-rss": {"task": "etl.extract_news", "schedule": C.BEAT_NEWS_SEC},
}
