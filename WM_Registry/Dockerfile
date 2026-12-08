FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY WM_Registry ./WM_Registry
RUN mkdir -p /data /certs
ENV DB_FILE=/data/wm_central.db CENTRAL_INTERNAL_URL=http://wm_central:5051 TLS_CERT_FILE=/certs/server.crt TLS_KEY_FILE=/certs/server.key PORT=5001 TOKEN_TTL_S=86400 PYTHONUNBUFFERED=1
EXPOSE 5001
CMD ["sh", "-c", "gunicorn --preload --certfile ${TLS_CERT_FILE} --keyfile ${TLS_KEY_FILE} --bind 0.0.0.0:${PORT} --workers 2 --threads 4 WM_Registry.WM_Registry:app"]
