FROM python:3.11-slim@sha256:db3ff2e1800a8581e2c48a27c3995339d47bdf046da21c7627accd3d51053a93
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/workspace
WORKDIR /workspace
COPY projects/flight_ops_intelligence/load /workspace/projects/flight_ops_intelligence/load
USER 10001
EXPOSE 8090
CMD ["python", "-m", "projects.flight_ops_intelligence.load.mock_weather"]
