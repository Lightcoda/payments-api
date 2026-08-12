FROM python:3.11-slim AS builder

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

FROM gcr.io/distroless/python3-debian12

WORKDIR /app

COPY --from=builder /usr/local /usr/local

COPY app.py .

ENV PYTHONPATH=/usr/local/lib/python3.11/site-packages

CMD ["app.py"]