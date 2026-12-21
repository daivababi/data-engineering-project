FROM python:3.11.18-slim-bookworm
WORKDIR /app
COPY docker/requirements-dashboard.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY dashboard/ .
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
