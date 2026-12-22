FROM python:3.12-slim

# Built by the portable-data-stack-* repos straight from this directory, at the
# tag their DATAMART_REF points to. The build context is this directory, not
# the repository root.

WORKDIR /generator

COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --no-cache --system -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

COPY generate.py .

CMD ["python3", "generate.py"]
