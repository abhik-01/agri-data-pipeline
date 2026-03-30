FROM apache/spark:3.5.0

USER root
WORKDIR /app
ENV PYTHONPATH=/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.2", "--conf", "spark.sql.legacy.parquet.nanosAsLong=true", "--conf", "spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED", "src/pipeline.py", "--config", "conf/pipeline.conf", "--stage", "all"]