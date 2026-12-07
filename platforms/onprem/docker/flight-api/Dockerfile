FROM python:3.11-slim@sha256:db3ff2e1800a8581e2c48a27c3995339d47bdf046da21c7627accd3d51053a93

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/workspace
WORKDIR /workspace
COPY projects/flight_ops_intelligence/requirements-api.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY projects/flight_ops_intelligence/api /workspace/projects/flight_ops_intelligence/api
COPY projects/flight_ops_intelligence/modules/settings.py /workspace/projects/flight_ops_intelligence/modules/settings.py
USER 10001
CMD ["uvicorn", "projects.flight_ops_intelligence.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-server-header"]
