FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY WM_Central ./WM_Central
RUN mkdir -p /data /certs
ENV DB_FILE=/data/wm_central.db PANEL_PORT=8080 INTERNAL_PORT=5051 TLS_CERT_FILE=/certs/server.crt TLS_KEY_FILE=/certs/server.key PYTHONUNBUFFERED=1
EXPOSE 5050 5051 8080
CMD ["sh", "-c", "python -m WM_Central.WM_Central 5050 ${KAFKA_BROKER} --cert ${TLS_CERT_FILE} --key ${TLS_KEY_FILE}"]
