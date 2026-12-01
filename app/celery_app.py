from celery import Celery

from app.config import settings

celery_app = Celery("imperion", broker=settings.REDIS_URL, include=["app.tasks"])
celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],  # never unpickle
    result_serializer="json",
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    task_ignore_result=True,
    task_default_queue="celery",
    broker_connection_retry_on_startup=True,
    broker_transport_options={"visibility_timeout": 300},  # redelivery of un-acked tasks after crash
    worker_hijack_root_logger=False,
    beat_schedule={
        "reconcile-stale-work": {
            "task": "reconcile_stale_work",
            "schedule": float(settings.RECONCILE_INTERVAL_SECONDS),
        }
    },
)
