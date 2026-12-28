FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md SOUL.md ./
COPY titan/ ./titan/
COPY run_gateway.py run_supervisor.py run_worker.py run_sandbox.py ./

RUN apt-get update \
    && apt-get install -y --no-install-recommends docker-cli \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --upgrade pip \
    && pip install . \
    && useradd -m -u 10001 titan \
    && chown -R titan:titan /app

USER titan

CMD ["python", "run_worker.py"]
