# Jupyter + PySpark (Python 3.11, Spark local mode) plus the few extra packages we need.
FROM quay.io/jupyter/pyspark-notebook:python-3.11
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
