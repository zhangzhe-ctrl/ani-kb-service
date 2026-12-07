"""D1 对象自管：RustFS（S3 兼容对象存储）直连 kb 自有 bucket（issue-058, ADR §D1）。

RustFS 为 S3 兼容存储，无专用 Python SDK——客户端继续使用 minio SDK
（S3 协议兼容，连接行为不变）。

kb 不再经 Core objects 中转登记/预签名，新建自有 bucket（默认
``ani-kb-docs``，e2e compose 先例名），key 规则：

    正本   {kb_id}/{doc_id}
    产物   {kb_id}/{doc_id}/images/{uuid}.{ext}   （#059 落地）

上传三步流（ADR §D1）：
    1. kb 签发预签名 PUT（本模块 ``presigned_put_object``，走
       publicEndpoint/NodePort 对外视角——前端浏览器可达）
    2. 前端直传 RustFS（不经过 kb/Core）
    3. complete 端点 HeadObject 校验（本模块 ``stat_object``，走
       internal/ClusterIP 视角——集群内取用）后登记 pending 文档

解析取用（ADR §D1 line 138）：解析时 kb 签发**内网视角**预签名 GET
URL（``presigned_get_object(view="internal")``，ClusterIP）给
rag-engine；**前端**取用图片产物走 ``view="public"``（NodePort，浏览器
集群外可达）；图片产物由 kb 直接 ``put_object`` 进同一 bucket（不再经
Core objects 中转）。

双视角 endpoint（对齐 Core Go ``MinIOObjectStore`` 先例
``pkg/adapters/objectstore/minio_store.go``）：
    presign PUT          → public_endpoint（对外 NodePort），空则 fallback 内网
    presign GET public   → public_endpoint（对外 NodePort），前端浏览器取用
    presign GET internal → endpoint（内网 ClusterIP），rag-engine 集群内取用
    stat / put           → endpoint（内网 ClusterIP），kb 进程在集群内走最短路径

固定 region（``us-east-1``，Core Go 先例 ``defaultMinIORegion``）：
minio SDK 的 ``presigned_put_object`` / ``presigned_get_object`` 在
构造器未传 region 时会先发 GetBucketLocation 网络请求——固定 region
后 presign 退化为纯本地字符串拼接（SigV4），签发路径零额外 IO。

minio SDK 为同步实现（urllib3 连接池，线程安全）：本模块以
``asyncio.to_thread`` 包装调用，gRPC handler（_grpc_loop 协程）与
uvicorn loop（consumer）都可直接 await，不阻塞事件循环。

懒导入 SDK：进程启动不依赖 RustFS 可达；``client``/``public_client``
注入点供单测 fake（需实现 presigned_put_object / presigned_get_object /
stat_object / put_object 方法）。
"""
from __future__ import annotations

import asyncio
import io
import logging
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

from app.core.config import settings

logger = logging.getLogger(__name__)

# End-of-stream marker for the sync minio iterator bridged through to_thread.
_VERSION_STREAM_END = object()


class ObjectStoreError(Exception):
    """直连 RustFS 操作失败（minio SDK 异常的统一包装）。"""


class ObjectNotFoundError(ObjectStoreError):
    """HeadObject 校验失败：对象不存在（NoSuchKey / 404）。

    与 RustFS 网络不可达区分开——complete 端点把本错误映射为业务
    拒绝 FAILED_PRECONDITION（对象未上传就登记是客户端流程违约），
    其余 ObjectStoreError 映射 UNAVAILABLE（基础设施故障）。
    """


def normalize_rustfs_endpoint(endpoint: str) -> str:
    """RUSTFS_ENDPOINT / RUSTFS_PUBLIC_ENDPOINT → minio SDK endpoint。

    新键 RUSTFS_*（旧键 MINIO_ENDPOINT / MINIO_PUBLIC_ENDPOINT 经
    config AliasChoices 回退，同语义）：形如 ``localhost:9000``（内网）
    或 ``10.10.1.66:31950``（NodePort 对外）。minio SDK 的 endpoint 参数
    要求不带 scheme（secure 布尔单独传），允许传入带 http/https scheme
    的值时剥掉 scheme。
    """
    endpoint = endpoint.strip()
    if "://" in endpoint:
        parts = urlsplit(endpoint)
        return parts.netloc or endpoint
    return endpoint


class RustfsObjectStore:
    """kb 自有 RustFS bucket 的异步客户端封装（同步 minio SDK + to_thread 桥接）。

    生产默认懒连接：首次操作时按 settings.rustfs_* 创建 minio SDK
    ``Minio`` 客户端（失败在首个操作上抛 ObjectStoreError）。两个
    endpoint 各一个客户端：
        ``_internal_client``：stat_object / HeadObject（集群内取用）
        ``_public_client``：presigned_put_object（对外视角签发）
    ``client`` 注入内部视角、``public_client`` 注入对外视角，单测 fake
    可只实现用到的方法子集。
    """

    def __init__(
        self,
        *,
        endpoint: str | None = None,
        public_endpoint: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        bucket: str | None = None,
        region: str | None = None,
        presign_ttl_seconds: int | None = None,
        secure: bool | None = None,
        client: Any = None,
        public_client: Any = None,
    ) -> None:
        self._endpoint = endpoint if endpoint is not None else settings.rustfs_endpoint
        # public endpoint: explicit arg or settings; empty string (either
        # source) means "single-node / dev — both views coincide" and
        # falls back to the internal endpoint (ADR §一-1.6).
        explicit_public = (
            public_endpoint
            if public_endpoint is not None
            else settings.rustfs_public_endpoint
        )
        self._public_endpoint = explicit_public or self._endpoint
        self._access_key = access_key if access_key is not None else settings.rustfs_access_key
        self._secret_key = secret_key if secret_key is not None else settings.rustfs_secret_key
        self._bucket = bucket if bucket is not None else settings.rustfs_bucket
        self._region = region if region is not None else settings.rustfs_region
        self._presign_ttl = (
            presign_ttl_seconds
            if presign_ttl_seconds is not None
            else settings.rustfs_presign_ttl_seconds
        )
        self._secure = secure if secure is not None else settings.rustfs_secure
        self._client = client          # 注入：内部视角 fake（stat）
        self._public_client = public_client  # 注入：对外视角 fake（presign）
        self._internal_built: Any = None
        self._public_built: Any = None

    # ── 客户端构造（懒；region 固定使 presign 纯本地计算）────────────────

    @property
    def bucket(self) -> str:
        """kb 自有 bucket 名（解析产物 markdown 占位 URL 的 ``bucket/key`` 前缀）。"""
        return self._bucket

    @property
    def presign_ttl_seconds(self) -> int:
        """预签名 URL 默认有效期（秒），随签发结果一并回传给调用方。"""
        return self._presign_ttl

    def _build_client(self, endpoint: str) -> Any:
        from minio import Minio

        return Minio(
            normalize_rustfs_endpoint(endpoint),
            access_key=self._access_key or None,
            secret_key=self._secret_key or None,
            secure=self._secure,
            region=self._region,
        )

    def _get_internal_client(self) -> Any:
        if self._client is not None:
            return self._client
        if self._internal_built is None:
            self._internal_built = self._build_client(self._endpoint)
        return self._internal_built

    def _get_public_client(self) -> Any:
        if self._public_client is not None:
            return self._public_client
        if self._public_built is None:
            self._public_built = self._build_client(self._public_endpoint)
        return self._public_built

    async def aclose(self) -> None:
        """进程退出路径钩子。minio SDK（urllib3 池）无显式 close，no-op。"""
        return None

    # ── 上传三步流（presign 签发 / complete 校验）────────────────────────

    async def presigned_put_object(self, *, key: str, expires_seconds: int | None = None) -> str:
        """签发预签名 PUT URL（对外/NodePort 视角，前端直传用）。

        key 规则见模块 docstring（正本 ``{kb_id}/{doc_id}``）。仅授权
        PUT 单一动词（minio presigned_put_object 固定 PUT，无 GET/List
        泄露面）。expires 上限 7 天（SDK 校验），kb 默认 900s
        （RUSTFS_PRESIGN_TTL_SECONDS，Core Go 先例 15 分钟）。

        region 已在构造器固定，SDK 退化为纯本地 SigV4 字符串拼接
        （无 GetBucketLocation 网络请求），故直接调用（不经 to_thread）：
        避免为一段无阻塞的 CPU 计算占用默认线程池（与 stat 的
        to_thread 共享池，避免互相挤占）。
        """
        ttl = expires_seconds if expires_seconds is not None else self._presign_ttl
        if ttl <= 0:
            raise ObjectStoreError(f"invalid presign TTL: {ttl!r}")
        client = self._get_public_client()
        try:
            url = client.presigned_put_object(
                self._bucket, key, timedelta(seconds=ttl)
            )
        except Exception as exc:
            raise ObjectStoreError(f"presign PUT {self._bucket}/{key} failed: {exc}") from exc
        return str(url)

    async def presigned_get_object(
        self,
        *,
        key: str,
        expires_seconds: int | None = None,
        view: str = "internal",
    ) -> str:
        """签发预签名 GET URL（视角随消费方而变）。

        - ``view="internal"``（默认，ClusterIP）：**解析时** kb 签发内网
          视角 URL 给 rag-engine 下载文档正本——集群内取用走最短路径，
          不暴露对外 NodePort（ADR §D1 line 138）。
        - ``view="public"``（NodePort）：**前端**取用图片产物——URL 由
          浏览器直连 RustFS 打开，必须签发对外可达地址（与
          ``presigned_put_object`` 同视角；对齐 Core Go
          ``SignedDownloadURL`` 先例：内网地址链接只在集群内可解析，
          集群外 DNS 失败）。

        key 规则同 PUT（正本 ``{kb_id}/{doc_id}``、产物
        ``{kb_id}/{doc_id}/images/{uuid}.{ext}``），仅授权 GET 单一动词。
        region 固定 → 纯本地 SigV4，直接调用不经 to_thread。
        """
        if view not in ("internal", "public"):
            raise ObjectStoreError(f"invalid presign view: {view!r}")
        ttl = expires_seconds if expires_seconds is not None else self._presign_ttl
        if ttl <= 0:
            raise ObjectStoreError(f"invalid presign TTL: {ttl!r}")
        client = (
            self._get_public_client()
            if view == "public"
            else self._get_internal_client()
        )
        try:
            url = client.presigned_get_object(
                self._bucket, key, timedelta(seconds=ttl)
            )
        except Exception as exc:
            raise ObjectStoreError(f"presign GET {self._bucket}/{key} failed: {exc}") from exc
        return str(url)

    async def put_object(
        self,
        *,
        key: str,
        content: bytes,
        content_type: str | None = None,
    ) -> None:
        """直传对象进 kb 自有 bucket（内网视角，解析产物图片用）。

        ADR §D1：解析产物图片由 kb 唯一读写，key 规则
        ``{kb_id}/{doc_id}/images/{uuid}.{ext}``。minio SDK ``put_object``
        为同步网络 IO，用 to_thread 桥接避免阻塞事件循环。
        """
        client = self._get_internal_client()

        try:
            await asyncio.to_thread(
                client.put_object,
                self._bucket,
                key,
                io.BytesIO(content),
                len(content),
                content_type=content_type or "application/octet-stream",
            )
        except Exception as exc:
            raise ObjectStoreError(f"put {self._bucket}/{key} failed: {exc}") from exc

    async def stat_object(self, *, key: str) -> dict[str, Any]:
        """HeadObject 校验（内网视角）：对象不存在时抛 ObjectNotFoundError。

        返回 {size, etag, content_type, last_modified}（complete 端点
        校验对象真实存在并登记 file_size_bytes 用）。minio SDK 对
        不存在的对象抛 ``minio.error.S3Error``（code="NoSuchKey"）或
        urllib3 MaxRetryError 网络错误——前者包装为
        ObjectNotFoundError（业务拒绝），后者保持 ObjectStoreError
        （基础设施故障）。
        """
        client = self._get_internal_client()
        try:
            stat = await asyncio.to_thread(client.stat_object, self._bucket, key)
        except Exception as exc:
            if _is_no_such_key(exc):
                raise ObjectNotFoundError(
                    f"stat {self._bucket}/{key} failed: object not found"
                ) from exc
            raise ObjectStoreError(f"stat {self._bucket}/{key} failed: {exc}") from exc
        return {
            "size": stat.size,
            "etag": stat.etag,
            "content_type": stat.content_type,
            "last_modified": stat.last_modified,
        }

    async def list_object_names(self, *, prefix: str) -> list[str]:
        """Read-only object-name inventory for the S3 disposition precheck.

        Uses the same complete recursive listing as remove_objects_by_prefix
        (all keys under the exact kb_id prefix); a failure raises
        ObjectStoreError so the caller reports unknown instead of an empty
        asset set.
        """
        client = self._get_internal_client()
        try:
            return await asyncio.to_thread(self._list_object_names, client, prefix)
        except Exception as exc:
            raise ObjectStoreError(f"list {self._bucket}/{prefix} failed: {exc}") from exc

    async def bucket_versioning_state(self) -> str:
        """Return the bucket versioning state without changing anything.

        ``remove_object`` on a versioned bucket leaves noncurrent versions
        and delete markers behind; the current adapter has no
        version-aware retirement contract. The disposal worker therefore
        checks this first and reports
        ``OBJECT_VERSION_RETIREMENT_UNSUPPORTED`` instead of treating a
        current-version delete as complete cleanup.

        Returns ``"Enabled"``, ``"Suspended"`` or ``"Off"``. A read failure
        raises ``ObjectStoreError`` so the caller can stay BLOCKED/unknown
        rather than assuming an unversioned bucket.
        """
        client = self._get_internal_client()
        try:
            versioning = await asyncio.to_thread(
                client.get_bucket_versioning, self._bucket
            )
        except Exception as exc:
            raise ObjectStoreError(
                f"get versioning for {self._bucket} failed: {exc}"
            ) from exc
        status = getattr(versioning, "status", None)
        if status in ("Enabled", "Suspended"):
            return str(status)
        return "Off"

    # ── 生命周期：受管对象版本清退（UB-04）────────────────────────────

    async def iter_owned_object_versions(
        self, scope: dict[str, Any]
    ):
        """Stream the complete version inventory of one trusted KB scope.

        ``scope`` is built from the original trusted sources (KB row /
        persisted KB_CREATE target / upload issue / disposal parent) and
        carries ``tenant_id``, ``kb_id``, ``storage_backend_ref``, ``bucket``
        and ``object_prefix``. The method never accepts an arbitrary bucket
        or prefix from a caller: the bucket must be this client's bucket and
        the prefix must be the original ``{kb_id}/`` range. Every returned
        key is checked to still be inside that range.

        Uses the pinned ``minio==7.2.15`` ``list_objects(recursive=True,
        include_version=True)`` iterator. The SDK performs the
        key-marker/version-id-marker pagination internally; this adapter
        only bridges each ``next()`` through ``asyncio.to_thread`` so the
        stream stays lazy. A pagination/protocol error is raised (wrapped
        with the SDK cause) instead of being treated as a complete empty
        listing.

        Yields ``(bucket, object_key, version_kind, object_version_id)``
        where ``version_kind`` is ``UNVERSIONED`` (empty version id),
        ``VERSION`` (including the literal S3 ``null`` version id) or
        ``DELETE_MARKER``.
        """
        bucket, prefix = self._version_scope_parts(scope)
        client = self._get_internal_client()
        try:
            iterator = await asyncio.to_thread(
                _iter_version_entries, client, bucket, prefix
            )
        except Exception as exc:
            raise ObjectStoreError(
                f"list versions {bucket}/{prefix} failed: {exc}"
            ) from exc
        while True:
            try:
                entry = await asyncio.to_thread(_next_version_entry, iterator)
            except Exception as exc:
                if isinstance(exc, ObjectStoreError):
                    raise
                raise ObjectStoreError(
                    f"list versions {bucket}/{prefix} failed: {exc}"
                ) from exc
            if entry is _VERSION_STREAM_END:
                return
            yield entry

    async def delete_owned_object_version(self, ref: dict[str, Any]) -> bool:
        """Delete exactly one persisted object version/marker identity.

        ``ref`` is the persisted child identity (tenant, KB, backend ref,
        bucket, key, version kind and version id). The adapter re-checks it
        against this client and the original ``{kb_id}/`` range so a caller
        cannot turn a version delete into a current-key delete in another
        bucket/prefix.

        ``VERSION``/``DELETE_MARKER`` are always deleted with the exact
        ``version_id`` (including the literal ``null``); only ``UNVERSIONED``
        uses the plain no-version delete. Errors stay ``ObjectStoreError``
        so the worker records a real failure instead of success.
        """
        tenant_id, kb_id, backend_ref, bucket, key, kind, version_id = (
            _validate_owned_version_ref(ref)
        )
        if bucket != self._bucket:
            raise ValueError(
                f"object version bucket {bucket!r} does not match the "
                f"configured bucket {self._bucket!r}"
            )
        client = self._get_internal_client()
        try:
            if kind == "UNVERSIONED":
                versioning = await asyncio.to_thread(
                    client.get_bucket_versioning, bucket
                )
                status = str(getattr(versioning, "status", "") or "").strip()
                if status:
                    raise ObjectStoreError(
                        f"bucket versioning changed to {status}; refusing an "
                        "unversioned delete"
                    )
                await asyncio.to_thread(
                    client.remove_object, bucket, key
                )
            else:
                await asyncio.to_thread(
                    client.remove_object, bucket, key, version_id=version_id
                )
        except ObjectStoreError:
            raise
        except Exception as exc:
            raise ObjectStoreError(
                f"remove {bucket}/{key} version={version_id or '-'} failed: {exc}"
            ) from exc
        return True

    def _version_scope_parts(self, scope: dict[str, Any]) -> tuple[str, str]:
        """Validate a trusted version scope and return (bucket, prefix)."""
        if not isinstance(scope, dict):
            raise ValueError("object version scope must be a mapping")
        tenant_id = str(scope.get("tenant_id") or "").strip()
        kb_id = str(scope.get("kb_id") or "").strip()
        backend_ref = str(scope.get("storage_backend_ref") or "").strip()
        bucket = str(scope.get("bucket") or "").strip()
        prefix = str(scope.get("object_prefix") or "")
        if not tenant_id or not kb_id or not backend_ref or not bucket:
            raise ValueError(
                "object version scope requires tenant_id, kb_id, "
                "storage_backend_ref and bucket"
            )
        expected_prefix = f"{kb_id}/"
        if prefix != expected_prefix:
            raise ValueError(
                f"object version scope prefix {prefix!r} is not the original "
                f"KB range {expected_prefix!r}"
            )
        backend_bucket = _bucket_from_backend_ref(backend_ref)
        if backend_bucket != bucket:
            raise ValueError(
                f"storage_backend_ref {backend_ref!r} does not match bucket "
                f"{bucket!r}"
            )
        if bucket != self._bucket:
            raise ValueError(
                f"object version bucket {bucket!r} does not match the "
                f"configured bucket {self._bucket!r}"
            )
        return bucket, prefix

    # ── 生命周期：删除清理（ADR §D1-删除）─────────────────────────────

    async def remove_object(self, *, key: str) -> bool:
        """按 key 删单个对象（内网视角）。不存在视为成功（幂等）。

        文档删除时清理正本 ``{kb_id}/{doc_id}``（KB-SPLIT-P1J #059）。
        minio SDK ``remove_object`` 对不存在的对象不报错（S3 DELETE 幂等），
        故本方法总是返回 True；真正的故障（网络/权限）抛 ObjectStoreError。
        """
        client = self._get_internal_client()
        try:
            await asyncio.to_thread(client.remove_object, self._bucket, key)
        except Exception as exc:
            raise ObjectStoreError(f"remove {self._bucket}/{key} failed: {exc}") from exc
        return True

    async def remove_objects_by_prefix(self, *, prefix: str) -> int:
        """按前缀批量删对象（内网视角），返回删除计数。

        文档删除清理图片产物 ``{kb_id}/{doc_id}/images/``；KB 删除清理
        全前缀 ``{kb_id}/``（KB-SPLIT-P1J #059，ADR §D1-删除）。先
        ``list_objects``（recursive）枚举再逐个 ``remove_object``——kb
        对象量级小（图片按文档聚合），无需分批 DeleteObjects 批量协议。
        单个对象删除失败使其抛 ObjectStoreError（调用方 best-effort 兜底）。
        """
        client = self._get_internal_client()
        try:
            names = await asyncio.to_thread(self._list_object_names, client, prefix)
        except Exception as exc:
            raise ObjectStoreError(f"list {self._bucket}/{prefix} failed: {exc}") from exc
        for name in names:
            try:
                await asyncio.to_thread(client.remove_object, self._bucket, name)
            except Exception as exc:
                raise ObjectStoreError(
                    f"remove {self._bucket}/{name} failed: {exc}"
                ) from exc
        return len(names)

    def _list_object_names(self, client: Any, prefix: str) -> list[str]:
        """枚举 prefix 下所有对象名（同步 SDK 迭代器；供 to_thread 调用）。"""
        return [
            obj.object_name
            for obj in client.list_objects(
                self._bucket, prefix=prefix, recursive=True
            )
        ]


def _is_no_such_key(exc: Exception) -> bool:
    """minio SDK NoSuchKey 识别（懒导入，进程启动不依赖 RustFS 可达）。"""
    from minio.error import S3Error

    return isinstance(exc, S3Error) and getattr(exc, "code", None) == "NoSuchKey"


def _iter_version_entries(
    client: Any, bucket: str, prefix: str
):
    """Sync streaming adapter over ``list_objects(include_version=True)``.

    Runs inside a thread; the SDK iterator performs the complete
    key-marker/version-id-marker pagination itself. Every key is checked
    against the original KB prefix and every delete marker must carry its
    own version id (a marker without an identity cannot be deleted safely).
    Exceptions (SDK or the checks below) propagate to the async wrapper.
    """
    for obj in client.list_objects(
        bucket, prefix=prefix, recursive=True, include_version=True
    ):
        key = getattr(obj, "object_name", None)
        if not isinstance(key, str) or not key:
            raise ObjectStoreError(
                f"list versions {bucket}/{prefix} returned an object "
                "without a key"
            )
        if not key.startswith(prefix):
            raise ObjectStoreError(
                f"list versions {bucket}/{prefix} returned key {key!r} "
                "outside the owned prefix"
            )
        raw_version_id = getattr(obj, "version_id", None)
        version_id = "" if raw_version_id is None else str(raw_version_id)
        if getattr(obj, "is_delete_marker", False):
            if not version_id:
                raise ObjectStoreError(
                    f"delete marker {key!r} has no version id"
                )
            kind = "DELETE_MARKER"
        elif version_id:
            kind = "VERSION"
        else:
            kind = "UNVERSIONED"
        yield bucket, key, kind, version_id


def _next_version_entry(iterator: Any) -> Any:
    """One ``next()`` of the sync SDK iterator, run via to_thread.

    Returns ``_VERSION_STREAM_END`` after EOF. Any SDK/pagination exception
    is raised unchanged so the async wrapper can surface it (never an empty
    inventory).
    """
    return next(iterator, _VERSION_STREAM_END)


def _bucket_from_backend_ref(backend_ref: str) -> str | None:
    """Parse the bucket out of ``rustfs:{bucket}:{endpoint}``.

    The endpoint may contain colons (host:port), so only the first two
    fields are split. Returns ``None`` for an unrecognised ref so callers
    report an unknown capability instead of guessing.
    """
    prefix = "rustfs:"
    if not backend_ref.startswith(prefix):
        return None
    bucket, sep, _endpoint = backend_ref[len(prefix):].partition(":")
    return bucket if sep and bucket else None


def _validate_owned_version_ref(
    ref: dict[str, Any],
) -> tuple[str, str, str, str, str, str, str]:
    """Validate one persisted child identity before deleting it.

    Returns ``(tenant_id, kb_id, storage_backend_ref, bucket, object_key,
    version_kind, object_version_id)``. The key must remain inside the
    original ``{kb_id}/`` range and the version-kind/version-id pair must be
    one of the three fixed shapes.
    """
    if not isinstance(ref, dict):
        raise ValueError("object version ref must be a mapping")
    tenant_id = str(ref.get("tenant_id") or "").strip()
    kb_id = str(ref.get("kb_id") or "").strip()
    backend_ref = str(ref.get("storage_backend_ref") or "").strip()
    bucket = str(ref.get("bucket") or "").strip()
    key = ref.get("object_key")
    version_kind = str(ref.get("version_kind") or "")
    raw_version_id = ref.get("object_version_id")
    version_id = "" if raw_version_id is None else str(raw_version_id)
    if not tenant_id or not kb_id or not backend_ref or not bucket:
        raise ValueError(
            "object version ref requires tenant_id, kb_id, "
            "storage_backend_ref and bucket"
        )
    if not isinstance(key, str) or not key:
        raise ValueError("object version ref requires a non-empty object_key")
    if not key.startswith(f"{kb_id}/"):
        raise ValueError(
            f"object key {key!r} is outside the original KB range {kb_id}/"
        )
    if _bucket_from_backend_ref(backend_ref) != bucket:
        raise ValueError(
            f"storage_backend_ref {backend_ref!r} does not match bucket "
            f"{bucket!r}"
        )
    if version_kind == "UNVERSIONED":
        if version_id:
            raise ValueError("UNVERSIONED must not carry an object_version_id")
    elif version_kind in ("VERSION", "DELETE_MARKER"):
        if not version_id:
            raise ValueError(
                f"{version_kind} requires a non-empty object_version_id"
            )
    else:
        raise ValueError(f"invalid object version kind: {version_kind!r}")
    return tenant_id, kb_id, backend_ref, bucket, key, version_kind, version_id


# 进程级单例（懒构造，构造无 IO；多租户共享 bucket，租户隔离由
# key 前缀 {kb_id}/ 承载）。同步 SDK 无 loop 绑定问题，单例可被
# kb 进程的两个事件循环（uvicorn / _grpc_loop）直接共享。
_default_object_store: RustfsObjectStore | None = None


def get_default_object_store() -> RustfsObjectStore:
    """Return the process-wide RustfsObjectStore singleton (lazy connect)."""
    global _default_object_store
    if _default_object_store is None:
        _default_object_store = RustfsObjectStore()
    return _default_object_store
