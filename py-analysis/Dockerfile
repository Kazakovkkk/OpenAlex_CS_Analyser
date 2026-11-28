FROM python:3.12.12-slim-bookworm

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY openalex_report ./openalex_report
COPY sql ./sql
COPY config/presets/remote.toml ./config/presets/remote.toml
CMD ["python", "-m", "openalex_report"]
