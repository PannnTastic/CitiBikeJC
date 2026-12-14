FROM citibike/app:py3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends chromium-headless-shell fonts-dejavu-core fonts-noto-color-emoji \
    && python -m pip install --no-cache-dir playwright==1.48.0 pymupdf==1.26.7

ENV CITIBIKE_BROWSER=/usr/bin/chromium-headless-shell HOME=/tmp
