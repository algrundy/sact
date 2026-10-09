FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir 'boto3==1.43.106' 'blake3==1.0.11' 'spacy==3.8.16' \
    'en-core-web-sm @ https://github.com/explosion/spacy-models/releases/download/en_core_web_sm-3.8.0/en_core_web_sm-3.8.0-py3-none-any.whl#sha256=1932429db727d4bff3deed6b34cfc05df17794f4a52eeb26cf8928f7c1a0fb85'
COPY services/python/vprose /app/vprose
ENV PYTHONPATH=/app
CMD ["python", "-m", "vprose", "serve"]
