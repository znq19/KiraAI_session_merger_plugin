"""
from __future__ import annotations

双世代会话访问层（session merger 专用）。

世代形态（特征识别，不绑版本号）：
- 2.x：SessionManager 持有常驻 ``chat_memory`` dict，同步读写；
- 3.0 rc.1+：会话 SQLite 持久化，接口全异步（``get_sessions``/``get_session``/
  ``update_session``/``delete_session``），无常驻缓存。

设计：
- **读**：插件大量同步内部函数（合并引擎/时间线/组解析）保持同步签名不变，
  2.x 直读 live dict；3.0 读 ``SessionMirror`` —— 由异步入口（消息钩子、命令、
  工具、API）先 ``refresh_mirror`` 预热（TTL 1.5s 内不重复拉取）。
  **增量刷新**：3.5.x 优先只拉元数据（``include_content=False``）+ 轻量计数
  （``get_session_message_counts``），只有 updated_at / chunk 数变化的会话才读
  content（通常每轮 1 个），避免每请求把全部会话记忆都读出来深拷贝。
- **写**：异步区（merge_engine 的摘要写回等）直接 ``sm_write_chunks``；
  同步区/线程区（``asyncio.to_thread`` 里的 ``_build_apply_result``）在 3.0 不能 await，
  写操作进**延迟队列**（defer list），由异步调用方在 to_thread 返回后冲刷
  （``flush_deferred``）；超时僵尸线程的迟到写入由 done-callback 兜底冲刷。
  `flush_deferred` 对硬重开改为「冲刷时重读最新记忆再应用变换」，不再用线程内
  的陈旧快照整段覆盖（防止丢掉期间 append 的新回合）。
"""

import asyncio
import copy
import hashlib
import inspect
import json
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

_MIRROR_ATTR = "_ksm_session_mirror"
_MIRROR_TTL = 1.5  # 秒；入口级刷新的节流窗口


def _to_int(value, default: int = 0) -> int:
    try:
        return int(value or 0)
    except Exception:
        return default


def _entry_from_session(s, content, chunk_count: Optional[int] = None) -> Dict[str, Any]:
    mem = [list(c) for c in (content or [])]
    return {
        "title": str(getattr(s, "session_title", "") or ""),
        "description": str(getattr(s, "session_description", "") or ""),
        "timestamp": _to_int(getattr(s, "updated_at", 0)),
        "memory": mem,
        "chunk_count": int(chunk_count) if chunk_count is not None else len(mem),
        "updated_at": _to_int(getattr(s, "updated_at", 0)),
        "kind": str(getattr(s, "kind", "im") or "im"),
    }


def _is_im_session(s) -> bool:
    """3.5.x 起 subagent/direct 等非 IM 会话不参与跨会话合并。"""
    return str(getattr(s, "kind", "im") or "im") == "im"


class SessionMirror:
    """3.0 的 chat_memory 等价镜像：{sid: {title, description, timestamp, memory, chunk_count}}。"""

    def __init__(self) -> None:
        self.data: Dict[str, Dict[str, Any]] = {}
        self.ts: float = 0.0

    async def refresh(self, sm, force: bool = False) -> None:
        now = time.monotonic()
        if not force and self.ts and (now - self.ts) < _MIRROR_TTL:
            return
        old = self.data
        data: Dict[str, Dict[str, Any]] = {}
        meta_only = False
        try:
            sessions = await sm.get_sessions(include_content=False)
            meta_only = True
        except TypeError:
            # 3.0 rc.1 等没有 include_content 关键字：退回带 content 的快照
            sessions = await sm.get_sessions()

        counts: Optional[Dict[str, int]] = None
        counter = getattr(sm, "get_session_message_counts", None)
        if callable(counter):
            try:
                res = counter(None)
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict):
                    counts = {str(k): _to_int(v) for k, v in res.items()}
            except Exception:
                counts = None

        dirty: List[Tuple[str, Any, Optional[int]]] = []
        for s in sessions or []:
            sid = getattr(s, "sid", None)
            if not sid:
                continue
            sid = str(sid)
            if not _is_im_session(s):
                continue
            ts = _to_int(getattr(s, "updated_at", 0))
            old_e = old.get(sid) or {}
            old_count = old_e.get("chunk_count")
            new_count = counts.get(sid) if counts is not None else None
            if (
                meta_only
                and old_e
                and old_e.get("updated_at") == ts
                and (
                    new_count is None
                    or old_count is None
                    or _to_int(old_count) == _to_int(new_count)
                )
                and old_e.get("memory") is not None
            ):
                # 没变化：复用旧 content（不读库、不深拷贝）
                data[sid] = {
                    "title": str(getattr(s, "session_title", "") or ""),
                    "description": str(getattr(s, "session_description", "") or ""),
                    "timestamp": ts,
                    "memory": old_e.get("memory") or [],
                    "chunk_count": _to_int(
                        old_count if old_count is not None else len(old_e.get("memory") or [])
                    ),
                    "updated_at": ts,
                    "kind": "im",
                }
                continue
            content = getattr(s, "content", None)
            if (not meta_only) or content or new_count == 0:
                data[sid] = _entry_from_session(s, content or [], new_count)
            else:
                dirty.append((sid, s, new_count))

        # 仅对有变化的会话读 content（通常 1 个）
        for sid, s, new_count in dirty:
            try:
                rec = await sm.get_session(sid, ensure_session=False)
            except Exception:
                rec = None
            if rec is None:
                old_e = old.get(sid)
                if old_e:
                    data[sid] = old_e
                continue
            if not _is_im_session(rec):
                continue
            data[sid] = _entry_from_session(rec, getattr(rec, "content", None), new_count)

        self.data = data
        self.ts = now

    async def refresh_sids(self, sm, sids: List[str], force: bool = False) -> None:
        """只刷新指定会话（当前会话 + 合并组成员）。"""
        now = time.monotonic()
        if not force and self.ts and (now - self.ts) < _MIRROR_TTL:
            return
        for sid in sids or []:
            sid = str(sid or "")
            if not sid:
                continue
            try:
                rec = await sm.get_session(sid, ensure_session=False)
            except Exception:
                continue
            if rec is None:
                self.data.pop(sid, None)
                continue
            if not _is_im_session(rec):
                self.data.pop(sid, None)
                continue
            self.data[sid] = _entry_from_session(rec, getattr(rec, "content", None))
        # 注意：这里只刷新了指定 sid 子集，不能把整表 ts 置新——否则其它被
        # invalidate（已 pop 条目）的会话会因 TTL 门控跳过下一次全量刷新，
        # 出现最长 1.5s 的镜像空洞。保留原 ts，让后续 TTL 全量刷新照常执行。


def is_legacy_sync_sm(sm) -> bool:
    """2.x 形态判定：有常驻 chat_memory dict。"""
    return hasattr(sm, "chat_memory")


def get_mirror(sm) -> SessionMirror:
    mirror = getattr(sm, _MIRROR_ATTR, None)
    if mirror is None:
        mirror = SessionMirror()
        setattr(sm, _MIRROR_ATTR, mirror)
    return mirror


def peek_mirror(sm) -> Dict[str, Dict[str, Any]]:
    """同步读镜像（未预热时返回空——异步入口负责 refresh）。"""
    return get_mirror(sm).data


async def refresh_mirror(
    sm, force: bool = False, sids: Optional[List[str]] = None
) -> None:
    """异步入口调用：2.x 直通（live dict 天然新鲜）；3.0 预热镜像。

    sids 非空时只刷新这些会话（当前会话/合并组成员），避免全表带 content 读。
    """
    if sm is None or is_legacy_sync_sm(sm):
        return
    mirror = get_mirror(sm)
    if sids is not None:
        await mirror.refresh_sids(sm, list(sids), force=force)
        return
    await mirror.refresh(sm, force=force)


async def refresh_mirror_sid(sm, sid: str) -> bool:
    """只刷新单个会话的镜像条目（3.0）。

    请求级对账发现不一致时用：只拉当前会话（一条 SQL），避免 get_sessions()
    把所有会话内容都读一遍。返回是否执行了更新。
    """
    if sm is None or is_legacy_sync_sm(sm) or not sid:
        return False
    s = await sm.get_session(sid, ensure_session=False)
    data = get_mirror(sm).data
    if s is None:
        data.pop(str(sid), None)
        return True
    if not _is_im_session(s):
        data.pop(str(sid), None)
        return True
    data[str(sid)] = _entry_from_session(s, getattr(s, "content", None))
    return True


def invalidate_mirror(sm, sid: Optional[str] = None) -> None:
    """写入/外部变更后调用：sid 级失效或整体打旧（下次入口强制刷新）。"""
    if sm is None or is_legacy_sync_sm(sm):
        return
    mirror = get_mirror(sm)
    if sid is None:
        mirror.ts = 0.0
    else:
        mirror.data.pop(str(sid), None)
        # 单条失效后，下次 refresh 需要对它重新读 content；整体 ts 保持（
        # 增量刷新会因条目缺失把它判为 dirty）。若要在 TTL 内立即看到，调用方
        # 可直接 refresh_mirror_sid()。
        mirror.ts = 0.0


# ── 异步区双世代读写助手 ────────────────────────────────────────────────────

async def sm_read_chunks(sm, sid: str) -> List[List[dict]]:
    if hasattr(sm, "read_memory"):
        return [list(c) for c in (sm.read_memory(sid) or [])]
    s = await sm.get_session(sid, ensure_session=False)
    return [list(c) for c in (s.content if s else [])]


async def sm_read_flat(sm, sid: str) -> List[dict]:
    if hasattr(sm, "fetch_memory"):
        return list(sm.fetch_memory(sid) or [])
    s = await sm.get_session(sid, ensure_session=False)
    return (s.flatten_content() if s else []) or []


async def wait_framework_write_lock(sm) -> None:
    """等框架当前正在进行的会话写入结束。

    3.0 的 update_session 是整段替换；KSM 的读-改-写不在框架 _write_lock 内，
    可能读到 update_memory 提交前的旧快照。写前先等锁释放，把窗口缩到最小。
    """
    lock = getattr(sm, "_write_lock", None)
    if lock is not None:
        try:
            async with lock:
                pass
        except Exception:
            pass


def _locked_save_available(sm) -> bool:
    """3.5.x：能在框架 _write_lock 内完成一次原子读-改-写。"""
    lock = getattr(sm, "_write_lock", None)
    db = getattr(sm, "db", None)
    save = getattr(sm, "_save_session", None)
    if lock is None or db is None or not callable(save):
        return False
    if not hasattr(db, "get_chat_session"):
        return False
    try:
        params = inspect.signature(save).parameters
        if len(params) < 4 and not any(
            p.kind == inspect.Parameter.VAR_POSITIONAL for p in params.values()
        ):
            return False
    except (TypeError, ValueError):
        return False
    try:
        from core.chat.memory_metadata import normalize_memory  # noqa: F401
    except Exception:
        return False
    return True


async def sm_transform_chunks(
    sm,
    sid: str,
    transform: Callable[[List[List[dict]]], Tuple[Optional[List[List[dict]]], Any]],
    *,
    event_type: str = "session_memory_written",
) -> Any:
    """原子读-改-写会话 content，返回 transform 的 info。

    transform(chunks) -> (new_chunks | None, info)；new_chunks 为 None 表示不写。
    - 2.x：同步读→变换→写（段内零 await，事件循环无法插入）；
    - 3.0（3.5.x）：在框架 ``_write_lock`` 内 读→变换→normalize→_save_session；
    - 3.0 旧版：等锁→读→变换→update_session（兼容回退）。
    """
    if hasattr(sm, "read_memory") and hasattr(sm, "write_memory"):
        chunks = [list(c) for c in (sm.read_memory(sid) or [])]
        new_chunks, info = transform(chunks)
        if new_chunks is not None:
            sm.write_memory(sid, new_chunks)
        return info

    if _locked_save_available(sm):
        from core.chat.memory_metadata import normalize_memory

        async with sm._write_lock:
            row = await sm.db.get_chat_session(sid)
            old_content = list((row or {}).get("content") or [])
            chunks = [list(c) for c in old_content]
            new_chunks, info = transform(chunks)
            if new_chunks is not None:
                new_content = normalize_memory(new_chunks, previous=old_content)
                await sm._save_session(
                    sid,
                    {"content": new_content},
                    event_type,
                    {
                        "session": sid,
                        "old_memory": old_content,
                        "new_memory": new_content,
                    },
                )
        invalidate_mirror(sm, sid)
        return info

    await wait_framework_write_lock(sm)
    chunks = await sm_read_chunks(sm, sid)
    new_chunks, info = transform(chunks)
    if new_chunks is not None:
        await sm_write_chunks(sm, sid, new_chunks, wait=False)
    return info


async def sm_write_chunks(sm, sid: str, chunks, *, wait: bool = True) -> None:
    """整体覆写会话内容（保留标题/描述/能力设置等元数据）。

    2.x 保持原有的「同步全量 JSON 落盘挪到线程」语义；3.0 走原生异步 upsert。
    写完同步失效镜像。
    """
    if wait:
        await wait_framework_write_lock(sm)
    if hasattr(sm, "write_memory"):
        await asyncio.to_thread(sm.write_memory, sid, chunks)
        return
    await sm.update_session(sid, content=chunks)
    invalidate_mirror(sm, sid)


async def sm_clear(sm, sid: str) -> None:
    """清空会话上下文（两代都保元数据：标题/能力设置不丢）。

    2.x：write_memory(sid, [])；3.0：update_session(sid, content=[])。
    """
    await wait_framework_write_lock(sm)
    if hasattr(sm, "write_memory"):
        sm.write_memory(sid, [])
        return
    await sm.update_session(sid, content=[])
    invalidate_mirror(sm, sid)


# ── 同步/线程区的延迟写（3.0 专用；2.x 仍直写）───────────────────────────────

def defer_or_write(sm, sid: str, chunks, defer: Optional[list], logger=None) -> None:
    """整体覆写。2.x 直写（保持线程区原语义）；3.0 必须入 defer 队列等异步冲刷。"""
    if hasattr(sm, "write_memory"):
        sm.write_memory(sid, chunks)
        return
    if defer is None:
        # 没有队列的 3.0 同步区 —— 不该发生（调用方都要传 defer），宁可告警也不静默丢写
        if logger:
            logger.warning("[MERGER] 新版异步接口下同步区写入未带 defer 队列，本笔写入被跳过 sid=%s", sid)
        return
    defer.append(("write", sid, chunks))


def defer_or_recreate(sm, sid: str, chunks, defer: Optional[list], logger=None) -> None:
    """delete+重建。2.x 直做；3.0 入队（删除→upsert 重建）。"""
    if hasattr(sm, "write_memory"):
        sm.delete_session(sid)
        sm.get_session_info(sid)  # recreate empty shell
        sm.write_memory(sid, chunks)
        return
    if defer is None:
        if logger:
            logger.warning("[MERGER] 新版异步接口下同步区删除重建未带 defer 队列，跳过 sid=%s", sid)
        return
    defer.append(("recreate", sid, chunks))


def defer_hard_reset(
    sm,
    sid: str,
    keep_turns: int,
    summary_chunk: Optional[list],
    write_through: bool,
    defer: Optional[list],
    logger=None,
) -> bool:
    """3.0 硬重开入队：只记录参数，冲刷时重读最新记忆再应用「留 keep 轮+融合摘要」。

    返回是否已入队（2.x 返回 False，由调用方直接同步写）。
    """
    if hasattr(sm, "write_memory"):
        return False
    if defer is None:
        if logger:
            logger.warning(
                "[MERGER] 新版异步接口下硬重开未带 defer 队列，本笔写入被跳过 sid=%s",
                sid,
            )
        return False
    defer.append(
        (
            "hard_reset",
            sid,
            max(1, int(keep_turns or 1)),
            copy.deepcopy(summary_chunk),
            bool(write_through),
        )
    )
    return True


def _apply_hard_reset_transform(
    chunks: List[List[dict]], keep_turns: int, summary_chunk: Optional[list]
) -> Optional[List[List[dict]]]:
    """把「剥头摘要 → 取最近 keep 轮 → 融合摘要」应用到给定 chunks。"""
    from .hard_reset import _clean_and_chunk, _split_head_summary, build_fused_chunks

    flat = [m for c in chunks for m in c if isinstance(m, dict)]
    _head, rest = _split_head_summary(flat)
    cs = _clean_and_chunk(rest)
    kept_chunks = cs[-keep_turns:] if len(cs) > keep_turns else cs[:]
    new_chunks = build_fused_chunks(kept_chunks, summary_chunk)
    if new_chunks == chunks:
        return None
    return new_chunks


async def _flush_hard_reset(
    sm, sid: str, keep_turns: int, summary_chunk: Optional[list], write_through: bool
) -> None:
    def _transform(chunks):
        new_chunks = _apply_hard_reset_transform(chunks, keep_turns, summary_chunk)
        return new_chunks, True

    if write_through:
        await sm_transform_chunks(sm, sid, _transform)
        return

    # delete + 重建：先按最新内容算好新 chunks，再删除重建（对齐旧语义：丢标题）
    chunks = await sm_read_chunks(sm, sid)
    new_chunks = _apply_hard_reset_transform(chunks, keep_turns, summary_chunk)
    if new_chunks is None:
        new_chunks = chunks
    record_own_delete(sm, sid, chunks)
    res = sm.delete_session(sid)
    if inspect.isawaitable(res):
        await res
    await sm.update_session(sid, content=new_chunks)
    invalidate_mirror(sm, sid)


async def flush_deferred(sm, defer: Optional[list], logger=None) -> int:
    """冲刷延迟写队列（异步区调用）。返回冲刷笔数。"""
    if not defer:
        return 0
    n = 0
    # 逐条出队：中途被取消（CancelledError）时未处理项仍留在队列，下次可重放；
    # 单项失败按旧语义丢弃（记日志后继续），避免同一条毒操作无限重试。
    while defer:
        op = defer[0]
        try:
            kind = op[0]
            if kind == "hard_reset":
                _, sid, keep_turns, summary_chunk, write_through = op
                await _flush_hard_reset(
                    sm, sid, keep_turns, summary_chunk, write_through
                )
            elif kind == "write":
                await sm_write_chunks(sm, op[1], op[2])
            elif kind == "recreate":
                sid = op[1]
                chunks = op[2]
                res = sm.delete_session(sid)
                if inspect.isawaitable(res):
                    await res
                await sm.update_session(sid, content=chunks)
                invalidate_mirror(sm, sid)
            else:
                defer.pop(0)
                if logger:
                    logger.warning("[MERGER] 未知延迟写操作 %s，跳过", kind)
                continue
            defer.pop(0)
            n += 1
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            defer.pop(0)
            if logger:
                logger.exception("[MERGER] 延迟写冲刷失败 op=%s: %s", op[0], e)
    return n


# ── 自删事件保护（hard_write_through=false 的 delete+重建）────────────────

_OWN_DELETES_ATTR = "_ksm_own_deletes"


def _fp_chunks(chunks) -> str:
    """对 chunk 列表做稳定指纹（忽略 _extra 等元数据）。"""
    h = hashlib.sha1()
    flat = []
    for c in (chunks or []):
        if isinstance(c, (list, tuple)):
            flat.extend(c)
        elif isinstance(c, dict):
            flat.append(c)
    for m in flat:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "")
        content = m.get("content")
        if isinstance(content, str):
            text = content
        else:
            try:
                text = json.dumps(content, ensure_ascii=False, sort_keys=True, default=str)
            except Exception:
                text = str(content)
        h.update(role.encode("utf-8", "replace"))
        h.update(b"\x1f")
        h.update(text[:600].encode("utf-8", "replace"))
        tcs = m.get("tool_calls")
        if tcs:
            try:
                h.update(b"\x1d")
                h.update(json.dumps(tcs, ensure_ascii=False, sort_keys=True, default=str)[:600].encode("utf-8", "replace"))
            except Exception:
                pass
        h.update(b"\x1e")
    return h.hexdigest()


def _own_bucket(sm) -> dict:
    if sm is None:
        return {}
    bucket = getattr(sm, _OWN_DELETES_ATTR, None)
    if not isinstance(bucket, dict):
        bucket = {}
        try:
            setattr(sm, _OWN_DELETES_ATTR, bucket)
        except Exception:
            return {}
    return bucket


def _valid_ts(ts) -> bool:
    return isinstance(ts, (int, float)) and not isinstance(ts, bool)


def record_own_delete(sm, sid: str, chunks, ttl: float = 60.0) -> None:
    """delete+重建前记录旧记忆指纹，供 session_deleted 事件消费。"""
    try:
        sid = str(sid or "")
        if not sid:
            return
        bucket = _own_bucket(sm)
        if bucket is None:
            return
        now = time.monotonic()
        # 顺带清理所有过期/畸形条目
        for k in list(bucket):
            lst = bucket.get(k) or []
            if not isinstance(lst, list):
                bucket.pop(k, None)
                continue
            lst = [e for e in lst if isinstance(e, (list, tuple)) and len(e) >= 2
                   and _valid_ts(e[1]) and now - float(e[1]) < ttl]
            if lst:
                bucket[k] = [list(e) for e in lst]
            else:
                bucket.pop(k, None)
        lst = bucket.setdefault(sid, [])
        lst.append([_fp_chunks(chunks), now])
        bucket[sid] = lst[-8:]
    except Exception:
        pass


def consume_own_delete(sm, sid: str, old_memory, ttl: float = 60.0) -> bool:
    """若 old_memory 匹配近期自删记录则消费一条并返回 True（忽略该事件）。"""
    try:
        sid = str(sid or "")
        if not sid:
            return False
        bucket = _own_bucket(sm)
        if bucket is None:
            return False
        lst = bucket.get(sid)
        if not isinstance(lst, list) or not lst:
            bucket.pop(sid, None)
            return False
        now = time.monotonic()
        clean = [list(e) for e in lst if isinstance(e, (list, tuple)) and len(e) >= 2
                 and _valid_ts(e[1]) and now - float(e[1]) < ttl]
        if not clean:
            bucket.pop(sid, None)
            return False
        fp = _fp_chunks(old_memory)
        for i, e in enumerate(clean):
            if e[0] == fp:
                clean.pop(i)
                if clean:
                    bucket[sid] = clean
                else:
                    bucket.pop(sid, None)
                return True
        # 指纹不匹配：视为真实外部删除，清掉该 sid 的全部记录
        bucket.pop(sid, None)
        return False
    except Exception:
        return False
