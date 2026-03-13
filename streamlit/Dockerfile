FROM python:3.11-slim

LABEL maintainer="data-platform-workshop"
LABEL description="Weather Real-Time Dashboard"

WORKDIR /app

COPY requirements/streamlit.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY streamlit/app.py app.py

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 8501

HEALTHCHECK CMD curl --fail http://localhost:8501/_stcore/health || exit 1

CMD ["streamlit", "run", "app.py", \
     "--server.port=8501", \
     "--server.address=0.0.0.0", \
     "--server.headless=true", \
     "--browser.gatherUsageStats=false"]
