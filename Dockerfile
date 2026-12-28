FROM python:3.12-slim
WORKDIR /app
COPY app.py demo.py stress_test.py openapi.yaml sample_leads.csv ./
COPY tests ./tests
ENV PORT=1806 DB_PATH=/data/demo.db
RUN mkdir -p /data
EXPOSE 1806
CMD ["python3", "app.py"]
