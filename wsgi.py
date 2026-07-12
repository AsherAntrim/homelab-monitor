"""WSGI entrypoint — initializes DB and starts pollers before serving."""
from app import app, init_db, start_pollers
import time

init_db()
app.config["start_time"] = time.time()
scheduler = start_pollers()

import atexit
atexit.register(scheduler.shutdown)
