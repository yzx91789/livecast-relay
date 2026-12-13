FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY relay.py /app/relay.py
CMD ["python3", "/app/relay.py"]
