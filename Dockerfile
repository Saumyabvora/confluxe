FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /app/watch_dir/incoming /app/watch_dir/processed /app/watch_dir/failed

CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000"]
