FROM python:3.11-slim-bookworm

WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/producer ./producer

# Non-root; /state is created here so the named volume inherits the owner.
RUN useradd --uid 1000 app && mkdir /state && chown app:app /state
USER app

CMD ["python", "-m", "producer.main"]
