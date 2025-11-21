# Custom Gunicorn/webserver configuration for Airflow
# Increase timeout and lower worker count for more stable startup in constrained environments
# https://docs.gunicorn.org/en/stable/settings.html

# Number of worker processes for handling requests
workers = 2

# Worker class (sync is default and fine for Airflow web UI)
worker_class = 'sync'

# Timeout for workers (seconds) — increase to avoid master timeout during heavy startup
timeout = 300

# Bind to all interfaces and the container port so Docker healthchecks and host mapping work
bind = "0.0.0.0:8080"

# Keepalive
keepalive = 2

# Logging
accesslog = '-'  # stdout
errorlog = '-'   # stderr
loglevel = 'info'

# In case Flask-Limiter warns about storage, silence or configure minimal storage backend here
# This file is loaded into the webserver process and can include other FAB/Gunicorn overrides as needed.
