FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gateway.py routing.py demo.py ledger.py policy.py dashboard.html ./
RUN mkdir /data && chown 10001 /data
ENV DATABASE_URL=sqlite+aiosqlite:////data/relay.db
USER 10001
CMD ["uvicorn","gateway:build","--factory","--host","0.0.0.0","--port","8000"]
