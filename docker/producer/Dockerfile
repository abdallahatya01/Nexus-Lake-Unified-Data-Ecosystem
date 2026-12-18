FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.2.3"
CMD ["python", "/app/stream_financial_data.py"]
