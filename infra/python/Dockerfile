# Lightweight Python runtime for the GBFS collector, serving migrations and the Streamlit web app.
FROM python:3.12.16-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/opt/project/src TZ=UTC
COPY requirements-app.txt /tmp/requirements-app.txt
RUN pip install --no-cache-dir -r /tmp/requirements-app.txt && pip freeze > /opt/PIP_FREEZE.txt \
 && useradd --create-home --uid 1000 app
USER app
WORKDIR /opt/project
