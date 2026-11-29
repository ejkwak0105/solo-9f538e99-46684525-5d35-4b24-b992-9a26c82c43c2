FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 中继控制面（FastAPI /docs）
EXPOSE 8000
# 中继 NTP UDP
EXPOSE 11123/udp
# 模拟上游 NTP UDP 与控制面（上游容器用）
EXPOSE 11001/udp 9001

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "-m", "app"]
