FROM python:3.11-slim@sha256:9534e5a8e315485d4061ed659af0fd78a284c015f9b73661b41d6bab25604534
WORKDIR /workspace
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DBT_PROFILES_DIR=/workspace/profiles
COPY projects/flight_ops_intelligence/dbt/requirements-dbt.txt /tmp/requirements-dbt.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dbt.txt
COPY projects/flight_ops_intelligence/dbt /workspace/dbt
COPY platforms/onprem/dbt/profiles.yml /workspace/profiles/profiles.yml
CMD ["dbt", "build", "--project-dir", "/workspace/dbt"]
