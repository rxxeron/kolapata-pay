FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY kolapata_pay ./kolapata_pay
EXPOSE 9100 9101 9102 9103 9104 9105 9106 9107
# Runs all 8 distributed microservices (gateway-edge binds to $PORT, default 9100).
# Override CMD with `uvicorn kolapata_pay.services:app --port <p>` and SERVICE_ROLE=<name> for per-container deployment.
CMD ["python", "-m", "kolapata_pay.launch_mesh"]
