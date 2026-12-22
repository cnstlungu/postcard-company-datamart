# The -py312 variant, not the plain tag: that one is Python 3.10, and duckdb 2.0
# needs 3.11 or newer.
FROM apache/superset:6.1.0-py312

# Built by the portable-data-stack-* repos straight from this directory, at the
# tag their DATAMART_REF points to, so the dashboard ships with the model it
# charts. The build context is this directory, not the repository root.

# Switching to root to install the required packages
USER root

COPY --chown=superset:superset ./assets .
COPY ./requirements.txt /tmp/requirements.txt
# Superset runs from the virtualenv in /app/.venv, and the image already has uv.
# --system would install next to the venv, where Superset never looks.
RUN uv pip install --no-cache --python /app/.venv/bin/python -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt
COPY --chown=superset:superset ./entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh
USER superset

# No credential reaches a layer. The Superset CLI refuses to run under its
# default SECRET_KEY, so these two schema commands get a throwaway one inline -
# it is never written to the image, and neither command stores anything
# encrypted with it. The DW connection, which Superset does encrypt, and the
# admin account are created at container start by entrypoint.sh using the real
# key from the environment. As build ARGs they showed up in `docker history`.
RUN SUPERSET_SECRET_KEY=schema-migration-only superset db upgrade
RUN SUPERSET_SECRET_KEY=schema-migration-only superset init

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["gunicorn", "--bind", "0.0.0.0:8088", "--access-logfile", "-", "--error-logfile", "-", "--workers", "1", "--worker-class", "gthread", "--threads", "20", "--timeout", "60", "--limit-request-line", "0", "--limit-request-field_size", "0", "superset.app:create_app()"]
