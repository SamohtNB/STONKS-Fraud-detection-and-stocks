FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.5.3
WORKDIR /app
COPY simulator.py .
CMD ["python", "-u", "simulator.py"]
