FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir streamlit==1.38.0 plotly==5.24.1 pandas pyarrow s3fs
COPY . /app
ENV PYTHONUNBUFFERED=1

EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
