FROM python:3.11-slim

WORKDIR /app

RUN pip install flask pymongo

COPY app.py /app/app.py
COPY load_mongodb.py /app/load_mongodb.py

EXPOSE 5000

CMD ["python", "app.py"]
