# rag-engine — 独立构建入口（RAG-SPLIT-P3 / issue-007，ADR 0001 §二-R1、阶段 3）
#
# 使用方式：make <target>
#
# 本文件自含门禁，**不依赖 kb 仓根 Makefile 与仓库根**：所有路径均相对
# `rag-engine/` 自身，配置（ruff.toml / pytest.ini）与脚本（scripts/）同目录，
# 可在独立检出中原样运行。与 kb 的发布入口互不影响：kb 用 `kb-v*` tag，
# 本服务用 `rag-v*` tag（见 docs/specs/semver-tagging.md）。

# 自动加载 .env（存在则注入，不存在不报错），并导出到子进程环境
-include .env
export

# 镜像构建（REGISTRY 与 kb-service-ci.yml L46-47 对齐）
REGISTRY ?= harbor.ani.internal/ani
# SemVer 独立版本：优先取 rag 专属 git tag（rag-v1.2.3 → 1.2.3 由 CI 剥离
# rag-v 前缀）；--match 'rag-v*' 严格限定只认 rag 自己的 tag，避免误取
# kb-v* 或 monorepo 其他服务的 v*.*.* tag（版本单一真源）。
# 无 rag tag 时 --always 回落短 commit（git 本身不报错），无 git 时回落 dev；
# 刻意不写 `2>/dev/null`——Windows cmd.exe 不认该重定向，会让 make 每次
# 解析变量都打一行 "The system cannot find the path specified."。
#
# 剥 `rag-v` 前缀：CI 推送的是 `rag-engine:1.2.3`（去掉 rag-v），本地
# `make image` 必须产出同名 tag，否则同一次发布在本地与 Harbor 上版本号
# 不一致。patsubst 对无前缀的 describe 结果（如 a46f423-dirty）原样返回，
# 故回落分支不受影响。
_GIT_VERSION := $(shell git describe --tags --match "rag-v*" --always --dirty || echo "dev")
VERSION ?= $(patsubst rag-v%,%,$(_GIT_VERSION))
IMAGE ?= $(REGISTRY)/rag-engine:$(VERSION)
IMAGE_BUILD := docker buildx build
IMAGE_BUILD_FLAGS := --load --sbom=true --provenance=mode=max

PYTHON ?= python
SCRIPTS := scripts

.PHONY: help test test-python lint lint-python compileall \
        validate-proto-pin validate-dockerfile image clean

# ── 帮助 ──────────────────────────────────────────────────────────────────────
help:
	@echo "ANI rag-engine 构建命令"
	@echo ""
	@echo "  门禁:"
	@echo "    make lint                  ruff + mypy（本目录自含配置）"
	@echo "    make compileall            python -m compileall 语法门禁"
	@echo "    make validate-proto-pin    同仓 rag.proto 双侧 sha256 一致"
	@echo "    make validate-dockerfile   EXPOSE 8001 50052 + requirements 全钉死"
	@echo "    make test-python           pytest（tests/）"
	@echo "    make test                  lint + compileall + validate-proto-pin + validate-dockerfile + test-python"
	@echo ""
	@echo "  镜像:"
	@echo "    make image                 构建 $(IMAGE)（VERSION=$(VERSION)）"
	@echo ""
	@echo "    make clean                 清理 __pycache__ / .pytest_cache"

# ── 门禁总入口 ────────────────────────────────────────────────────────────────
test: lint compileall validate-proto-pin validate-dockerfile test-python
	@echo "✅ rag-engine gate valid"

# ── 测试 ──────────────────────────────────────────────────────────────────────
test-python:
	@echo "→ rag-engine pytest..."
	$(PYTHON) -m pytest -q
	@echo "✅ rag-engine tests valid"

# ── 代码检查 ──────────────────────────────────────────────────────────────────
lint: lint-python

lint-python:
	@echo "→ rag-engine ruff（scripts + main.py + app + tests）..."
	$(PYTHON) -m ruff check .
	@echo "→ rag-engine mypy（门禁脚本）..."
	$(PYTHON) -m mypy --ignore-missing-imports $(SCRIPTS)
	@echo "✅ rag-engine lint valid"

# ── 语法门禁 ─────────────────────────────────────────────────────────────────
# 逐目录显式列举而非 `.`：避免递归扫进本地 .venv（含 Python 3.12 语法文件，
# 见 ADR §8.7 / #006 记录），也不需要跨 shell 行为不一致的 -x 正则。
# 生成的 __pycache__ 由 .gitignore/.dockerignore 排除，`make clean` 可清。
compileall:
	@echo "→ rag-engine compileall..."
	$(PYTHON) -m compileall -q main.py app tests $(SCRIPTS)
	@echo "✅ rag-engine compileall valid"

# ── 契约 / 镜像前置门禁 ───────────────────────────────────────────────────────
validate-proto-pin:
	@echo "→ 校验 rag.proto 同仓双侧 sha256（proto/rag/v1 ↔ app/grpc）..."
	$(PYTHON) $(SCRIPTS)/validate_proto_pin.py

validate-dockerfile:
	@echo "→ 校验 Dockerfile EXPOSE 与 requirements 钉死..."
	$(PYTHON) $(SCRIPTS)/validate_dockerfile.py

# ── 镜像构建（context 即 rag-engine/ 自身，Dockerfile `COPY . .` 零改动） ─────
# 构建前跑全量门禁：镜像内容必须来自通过门禁的代码。
image: test
	@echo "→ 构建 rag-engine 镜像 $(IMAGE)..."
	$(IMAGE_BUILD) $(IMAGE_BUILD_FLAGS) -t $(IMAGE) -f Dockerfile .
	@echo "✅ rag-engine image built: $(IMAGE)"

# ── 清理 ──────────────────────────────────────────────────────────────────────
clean:
	@echo "→ 清理 Python 缓存..."
	$(PYTHON) -c "import pathlib, shutil; [shutil.rmtree(p, ignore_errors=True) for p in pathlib.Path('.').rglob('__pycache__') if '.venv' not in p.parts]; [shutil.rmtree(p, ignore_errors=True) for p in ('.pytest_cache', '.mypy_cache', '.ruff_cache')]"
	@echo "✅ cleaned"
