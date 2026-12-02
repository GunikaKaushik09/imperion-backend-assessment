import os

# Must happen before `app` is imported anywhere: one event loop per test => no pooled conns.
os.environ.setdefault("DB_NULL_POOL", "true")
os.environ.setdefault("LOG_LEVEL", "WARNING")
