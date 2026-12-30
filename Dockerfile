FROM python:3.13-slim
WORKDIR /app
COPY node.py .
USER nobody
CMD ["python", "-u", "node.py"]
