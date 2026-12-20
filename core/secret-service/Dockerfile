# Build context: core/ (docker build -f core/secret-service/Dockerfile core), so the image can take
# the shared run clock from core/common/. Dockerfile.dockerignore keeps the context to these inputs.
FROM python:3.13-slim
WORKDIR /app
COPY secret-service/main.py secret-service/identities.py common/run_control.py /app/
EXPOSE 8650
CMD ["python", "/app/main.py"]
