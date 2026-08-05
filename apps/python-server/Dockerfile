FROM python:3.13-slim

WORKDIR /app
COPY server.py .
USER 10001:10001
EXPOSE 8080
CMD ["python", "-u", "server.py"]
