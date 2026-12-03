# 1. Dasar: image Airflow resmi
FROM apache/airflow:3.4.0-python3.12

# 2. Install Java (apt butuh akses root)
USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

# 3. Kembali ke user biasa
USER airflow

# 4. Library Python NQP
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt