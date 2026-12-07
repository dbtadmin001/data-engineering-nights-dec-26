FROM python:3.11-slim@sha256:db3ff2e1800a8581e2c48a27c3995339d47bdf046da21c7627accd3d51053a93

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/workspace
WORKDIR /workspace
COPY projects/flight_ops_intelligence/requirements-lakehouse.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY projects/flight_ops_intelligence/lakehouse /workspace/projects/flight_ops_intelligence/lakehouse
COPY projects/flight_ops_intelligence/modules/settings.py /workspace/projects/flight_ops_intelligence/modules/settings.py
CMD ["python", "-m", "projects.flight_ops_intelligence.lakehouse.provision"]
