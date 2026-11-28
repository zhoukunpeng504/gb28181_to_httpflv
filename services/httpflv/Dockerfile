FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py ./
COPY utils ./utils
RUN mkdir -p /data/http_ps_streamer && chown root /data/http_ps_streamer
#USER 65532:65532
USER root
EXPOSE 8008
CMD ["python", "server.py"]
