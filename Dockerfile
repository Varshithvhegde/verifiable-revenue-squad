FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY spyne_squad ./spyne_squad
COPY contracts ./contracts
RUN pip install --no-cache-dir .
COPY . .
ENTRYPOINT ["spyne-squad"]
