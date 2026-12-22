FROM prefecthq/prefect:3.7.6-python3.11
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ src/
CMD ["python", "src/pipeline.py"]
