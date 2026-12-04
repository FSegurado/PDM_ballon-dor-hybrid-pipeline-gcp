# Frontend do ranking parcial 2027 (Cloud Run, privado). Build a partir da RAIZ do repositório:
#   gcloud builds submit --config frontend/cloudbuild.yaml .
FROM python:3.11-slim
WORKDIR /app
COPY frontend/requirements.txt frontend/requirements.txt
RUN pip install --no-cache-dir -r frontend/requirements.txt
COPY frontend/main.py frontend/index.html frontend/
ENV PYTHONUNBUFFERED=1
CMD exec uvicorn frontend.main:app --host 0.0.0.0 --port ${PORT:-8080}
