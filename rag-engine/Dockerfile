# rag-engine — RAG core (parse/chunk/embed/retrieve/generate) FastAPI + gRPC
FROM python:3.11-slim

WORKDIR /app

# System deps for pymupdf / docling wheels
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc python3-dev libffi-dev \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 显式复制运行时所需文件（不用 COPY . .）：app/ 代码包 + main.py 入口，
# 构建期工件（tests/scripts/Makefile/pytest.ini/ruff.toml 等）一律不入镜像，
# 不再依赖 .dockerignore 兜底。
COPY app ./app
COPY main.py .

# 非 root 运行（安全加固，对齐根目录 Dockerfile 规范）：运行时只读根文件
# 系统，仅需读代码/写 /tmp，故用无特权用户；uid/gid 固定 10001 便于 K8s
# securityContext 对齐，避免构建环境检出权限为 0700/0600 时 Permission denied。
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app \
    && chown -R app:app /app
USER app

EXPOSE 8001 50052

CMD ["python", "main.py"]
