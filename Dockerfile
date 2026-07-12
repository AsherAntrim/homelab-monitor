FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    openssh-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /data /app/ssh

EXPOSE 8097

CMD ["gunicorn", "--bind", "0.0.0.0:8097", "--workers", "1", "--threads", "4", "--timeout", "120", "--preload", "wsgi:app"]
