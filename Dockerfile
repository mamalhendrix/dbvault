FROM python:3.12-slim-bookworm
ARG MONGO_TOOLS=https://fastdl.mongodb.org/tools/db/mongodb-database-tools-debian12-x86_64-100.10.0.deb
RUN apt-get update && apt-get install -y --no-install-recommends default-mysql-client postgresql-client curl ca-certificates \
 && curl -fsSL $MONGO_TOOLS -o /tmp/m.deb && apt-get install -y /tmp/m.deb && rm /tmp/m.deb && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt . 
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV DATA_DIR=/data
EXPOSE 8080
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080"]
