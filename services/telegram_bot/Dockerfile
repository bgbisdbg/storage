FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
ENV PYTHONUNBUFFERED=1

# конкретный бот выбирается через command в docker-compose (python -m <bot>.main)
CMD ["python", "-m", "analyst.main"]
