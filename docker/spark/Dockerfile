FROM apache/spark:3.5.1
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir "fastavro==1.9.7"
RUN mkdir -p /checkpoints && chmod 777 /checkpoints
