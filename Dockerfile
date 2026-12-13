FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 \
    PORT=8080
WORKDIR /app
COPY relay.py /app/relay.py
EXPOSE 8080
CMD ["python3", "/app/relay.py"]
