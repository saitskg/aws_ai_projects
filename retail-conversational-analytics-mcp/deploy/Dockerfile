FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --uid 10001 --create-home appuser \
    && mkdir /app/auth-state \
    && chown appuser:appuser /app/auth-state
COPY mcp_app ./mcp_app
USER appuser
ENV PYTHONUNBUFFERED=1 FASTMCP_HOME=/app/auth-state
EXPOSE 8000
CMD ["python", "-m", "mcp_app.server"]
