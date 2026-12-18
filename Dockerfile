FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY revenue_squad ./revenue_squad
RUN pip install --no-cache-dir .
COPY . .
ENTRYPOINT ["revenue-squad"]
