FROM python:3.12.12-slim
WORKDIR /app
COPY hw5/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY mapreduce.py /app/mapreduce.py
COPY hw5/src/ /app/
ENV PYTHONUNBUFFERED=1 AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
ENTRYPOINT ["python", "runner.py"]
