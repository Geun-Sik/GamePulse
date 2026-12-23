FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gamepulse ./gamepulse
COPY tests ./tests
ENTRYPOINT ["python", "-m", "gamepulse"]
