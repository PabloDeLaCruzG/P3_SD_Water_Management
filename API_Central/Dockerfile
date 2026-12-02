FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY API_Central/ .
RUN mkdir -p /data
ENV DB_FILE=/data/wm_central.db PORT=5000 PYTHONUNBUFFERED=1
EXPOSE 5000
CMD ["gunicorn", "--preload", "-b", "0.0.0.0:5000", "API_Central:app"]