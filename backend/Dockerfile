# One image for every Python process of FitClub, including the Ray nodes: the process is chosen
# by ROLE. A Ray client must have the same Python and Ray versions as the cluster, and Ray
# workers must import the task code: one image from one uv.lock guarantees both.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/srv/.venv/bin:$PATH" \
    PYTHONPATH=/srv
WORKDIR /srv

# dependencies first: this layer is rebuilt only when pyproject.toml or uv.lock change
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --group ray

COPY fitclub ./fitclub
RUN mkdir -p /data /faults

EXPOSE 8000
CMD ["python", "-m", "fitclub.main"]
