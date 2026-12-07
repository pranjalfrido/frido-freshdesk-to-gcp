FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY freshdesk_to_bq.py .
COPY freshdesk_missing_data.py .

CMD ["python", "-u", "freshdesk_missing_data.py"]
