from __future__ import annotations

import asyncio
import random
import threading
import time
from contextlib import asynccontextmanager
from typing import Dict, List, Optional, Tuple

from core.agent.message import OpenAIMessage
from core.provider import LLMRequest

from .anchor import inject_window_anchor
from .group_resolver import GroupResolver
from .hard_reset import (
    hard_reset_members,
    read_reset_parts,
)
from .memory_access import pick_member_sids
from .session_mirror import (
    flush_deferred, refresh_mirror, sm_transform_chunks,
)
from .observe_pool import ObservePool
from .reset_policy import (
    SoftResetState,
    apply_round_cap,
    apply_soft_trim,
    count_messages_tokens,
)
from .summarizer import (
    SUMMARY_MARKER,
    build_summary_chunk,
    covered_anchor,
    dropped_fingerprint,
    extract_summary_text,
    is_summary_chunk,
    merge_summaries,
    message_fingerprint,
    self_compress_summary,
    summarize_history,
)
from core.utils.path_utils import get_data_path
from .timeline import TimelineBuilder


class MergeEngine:
    """读时合并 + 软/硬重启 + 未唤醒偷看。"""

    def __init__(
        self,
        session_mgr,
        resolver: GroupResolver,
        timeline: TimelineBuilder,
        observe_pool: Optional[ObservePool] = None,
        max_merged_chunks: int = 10,
        merge_token_limit: int = 30000,
        merge_keep_turns: int = 6,
        merge_reset_mode: str = "soft",
        merge_check_interval_sec: int = 60,
        chars_per_token: float = 2.0,
        max_merge_sessions: int = 8,
        other_session_timeout: int = 20,
        other_session_timeout_private: int = 0,
        other_session_timeout_group: int = 0,
        unmentioned_probability: float = 0.01,
        peek_max_messages: int = 3,
        source_tag_mode: str = "prefix",
        enable_window_anchor: bool = True,
        window_anchor_prompt: str = "",
        merge_build_timeout_sec: float = 5.0,
        ctx=None,
        summarize_mode: str = "off",
        summarize_model: str = "",
        summarize_timeout_sec: float = 60.0,
        summarize_max_input_chars: int = 10000,
        summarize_max_output_chars: int = 5000,
        summarize_prompt_template: str = "",
        enable_summary_logging: bool = False,
        summary_store=None,
        cumulative_summary: bool = True,
        merge_prompt_template: str = "",
        self_compress_prompt_template: str = "",
        write_through: bool = True,
        merge_order_mode: str = "time",
        merge_trigger_mode: str = "tokens",
        merge_trigger_rounds: int = 0,
        preprocess_tools: bool = True,
        tool_max_chars: int = 2000,
        preprocess_in_sync: bool = False,
        merge_timeout_sec: float = 120.0,
        preheat_ratio: float = 0.7,
        sync_wait_timeout: float = 0.0,
        continuous_merge_strategy: str = "append_then_merge",
        background_merge_max_concurrent: int = 5,
        background_merge_timeout_sec: float = 120.0,
        replace_concat_after_merge: bool = True,
        background_merge_retry_interval_sec: float = 30.0,
        background_merge_max_retries: int = 3,
        max_concat_summary_chars: int = 5000,
        concat_overflow_strategy: str = "self_compress",
        debug: bool = False,
        log_preview: bool = False,
        reset_command_enabled: bool = False,
        logger=None,
    ):
        self.session_mgr = session_mgr
        self.resolver = resolver
        self.timeline = timeline
        self.observe_pool = observe_pool
        self.max_merged_chunks = max(1, int(max_merged_chunks or 10))
        self.merge_token_limit = max(0, int(merge_token_limit or 30000))
        self.merge_keep_turns = max(1, int(merge_keep_turns or 6))
        self.merge_reset_mode = (merge_reset_mode or "soft").strip().lower()
        if self.merge_reset_mode not in ("soft", "hard"):
            self.merge_reset_mode = "soft"
        self.merge_build_timeout_sec = max(1.0, float(merge_build_timeout_sec or 5.0))
        self.chars_per_token = float(chars_per_token or 2.0)
        self.max_merge_sessions = max(1, int(max_merge_sessions or 8))
        self.other_session_timeout = int(other_session_timeout or 0)
        self.other_session_timeout_private = int(other_session_timeout_private or 0)
        self.other_session_timeout_group = int(other_session_timeout_group or 0)
        self.unmentioned_probability = float(unmentioned_probability or 0)
        self.peek_max_messages = max(1, int(peek_max_messages or 3))
        self.source_tag_mode = source_tag_mode or "prefix"
        self.enable_window_anchor = enable_window_anchor
        self.window_anchor_prompt = window_anchor_prompt or ""
        self.debug = debug
        self.log_preview = log_preview
        self.logger = logger
        # 重开前摘要（仅 hard 模式生效）
        self.ctx = ctx
        self.summarize_mode = (summarize_mode or "off").strip().lower()
        if self.summarize_mode not in ("off", "sync", "async"):
            self.summarize_mode = "off"
        self.summarize_model = str(summarize_model or "")
        self.summarize_timeout_sec = float(summarize_timeout_sec or 60.0)
        # 0 是合法值（无上限），不能用 `or 默认值`
        self.summarize_max_input_chars = (
            int(summarize_max_input_chars)
            if summarize_max_input_chars is not None
            else 6000
        )
        self.summarize_max_output_chars = (
            int(summarize_max_output_chars)
            if summarize_max_output_chars is not None
            else 3000
        )
        self.summarize_prompt_template = str(summarize_prompt_template or "")
        self.enable_summary_logging = bool(enable_summary_logging)
        # 累积摘要（借鉴 CCS：旧摘要 + 新增量合并，不再层层有损叠加）
        self.summary_store = summary_store
        self.cumulative_summary = bool(cumulative_summary)
        self.merge_prompt_template = str(merge_prompt_template or "")
        self.self_compress_prompt_template = str(self_compress_prompt_template or "")
        # 写穿式硬重开（不 delete_session，保留会话元信息）
        self.write_through = bool(write_through)
        # 合并排序模式：time（时间交错）/ session_blocks（按会话分块，当前会话最后）
        self.merge_order_mode = (merge_order_mode or "time").strip().lower()
        if self.merge_order_mode not in ("time", "session_blocks"):
            self.merge_order_mode = "time"
        # 双触发：tokens=合并视图估算超限；rounds=成员磁盘轮数对齐框架窗口
        self.merge_trigger_mode = (merge_trigger_mode or "tokens").strip().lower()
        if self.merge_trigger_mode not in ("tokens", "rounds", "either"):
            self.merge_trigger_mode = "tokens"
        self.merge_trigger_rounds = max(0, int(merge_trigger_rounds or 0))
        # 摘要输入预处理（超长 tool 结果/图片描述先压缩再摘要）
        self.preprocess_tools = bool(preprocess_tools)
        self.tool_max_chars = max(200, int(tool_max_chars or 2000))
        # sync 关键路径默认不做预处理（可能耗时数分钟），只留在 async/手动路径
        self.preprocess_in_sync = bool(preprocess_in_sync)
        # 合并/自压缩独立超时（超时快速退化拼接，避免阻塞回复）
        self.merge_timeout_sec = max(1.0, float(merge_timeout_sec or 120.0))
        # 持续后台压缩：阈值与 sync 等待时间
        self.preheat_ratio = max(0.0, min(1.0, float(preheat_ratio if preheat_ratio is not None else 0.7)))
        self.sync_wait_timeout = max(0.0, float(sync_wait_timeout if sync_wait_timeout is not None else 0.0))
        # 持续压缩合并策略
        self.continuous_merge_strategy = str(continuous_merge_strategy or "append_then_merge").lower()
        if self.continuous_merge_strategy not in ("immediate", "append_then_merge", "append_only"):
            self.continuous_merge_strategy = "append_then_merge"
        self.background_merge_max_concurrent = max(1, int(background_merge_max_concurrent or 5))
        self.background_merge_timeout_sec = max(1.0, float(background_merge_timeout_sec or 120.0))
        self.replace_concat_after_merge = bool(replace_concat_after_merge if replace_concat_after_merge is not None else True)
        self.background_merge_retry_interval_sec = max(1.0, float(background_merge_retry_interval_sec or 30.0))
        self.background_merge_max_retries = max(0, int(background_merge_max_retries if background_merge_max_retries is not None else 3))
        self.max_concat_summary_chars = max(500, int(max_concat_summary_chars if max_concat_summary_chars is not None else 5000))
        self.concat_overflow_strategy = str(concat_overflow_strategy or "self_compress").lower()
        if self.concat_overflow_strategy not in ("self_compress", "truncate_fifo", "none"):
            self.concat_overflow_strategy = "self_compress"
        # per-group 重开锁：手动命令与自动 hard 重开互斥（threading.Lock，
        # 因为自动重开发生在 to_thread 的 _build_apply_result 里）
        self._reset_locks: Dict[str, threading.Lock] = {}
        # 上次重开后视图仍超预算标记：驱动下次重开降级 keep（比旧时间窗可靠）
        self._still_over: Dict[str, bool] = {}
        # 重开谱系：每个 sid 每次硬重开/清空 +1，防止旧预热/后台结果污染新状态
        self._reset_gen: Dict[str, int] = {}
        # async 补写任务：sid -> Task
        self._summary_tasks: dict = {}
        # 预热结果消费方之一：手动压缩重开命令是否启用（另一方是 hard 自动重开）
        self.reset_command_enabled = bool(reset_command_enabled)
        # 持续后台压缩：sid -> Task / 结果暂存
        # （暂存由事件循环与 to_thread 工作线程共同读写：GIL 下按引用原子操作，
        #   跨线程写入以整体替换为主，避免就地复合修改）
        self._preheat_tasks: dict = {}
        self._preheat_pending: dict = {}
        # 后台合并/自压缩任务：sid -> Task
        self._background_merge_tasks: dict = {}
        # 后台合并成功后等待替换到框架记忆的摘要：sid -> (old_final, new_final)
        self._pending_replace: dict = {}
        # 限制并发后台压缩任务数，避免多个合并组成员同时抢 LLM 导致彼此超时
        self._preheat_sem = asyncio.Semaphore(self.background_merge_max_concurrent)
        self._soft_state = SoftResetState(
            keep_turns=self.merge_keep_turns,
            check_interval_sec=int(merge_check_interval_sec or 0),
        )

    def _log(self, msg: str, *args):
        if self.logger and (self.debug or msg.startswith("[MERGER]")):
            try:
                self.logger.info(msg, *args)
            except Exception:
                pass

    def _get_reset_lock(self, group_id: str) -> threading.Lock:
        lock = self._reset_locks.get(group_id)
        if lock is None:
            # 内存治理：长期运行下按 group 无界增长，超上限时淘汰当前未持有的锁
            if len(self._reset_locks) >= 256:
                for gid, old in list(self._reset_locks.items()):
                    if not old.locked():
                        self._reset_locks.pop(gid, None)
            lock = threading.Lock()
            self._reset_locks[group_id] = lock
        return lock

    @asynccontextmanager
    async def _async_reset_lock(self, group_id: str):
        """事件循环侧获取 per-group 重开锁（锁本体始终是 threading.Lock）。

        只把「阻塞获取」挪进 worker 线程（to_thread），持锁方在 to_thread 里做
        N×全量落盘时不再冻结整个事件循环；to_thread 内的持锁段保持不变。
        不在 asyncio.Lock 与 threading.Lock 间混用同一把锁。
        """
        lock = self._get_reset_lock(group_id)
        # shield：外层 cancel 打不断 worker 线程里的 acquire；若真被取消，
        # 补一个「拿到锁后配对释放」的回调，防锁泄漏（否则该组锁永久被占）
        acquire_task = asyncio.ensure_future(asyncio.to_thread(lock.acquire))
        try:
            await asyncio.shield(acquire_task)
        except asyncio.CancelledError:
            def _pair_release(fut):
                if not fut.cancelled() and fut.exception() is None:
                    try:
                        lock.release()
                    except Exception:
                        pass
            acquire_task.add_done_callback(_pair_release)
            raise
        try:
            yield
        finally:
            lock.release()

    def _host_window(self) -> int:
        """框架会话窗口（chunk 数）。

        KiraAI v2.34.2 起 `SessionManager.max_memory_length` 实例属性被移除
        （改为内部按配置现读），继续 getattr 会静默回落到硬编码 10 —— 明明窗口是 50，
        却按 10 触发合并。这里按版本依次尝试：老属性 → 配置 → 框架自己的取值方法。
        """
        manager = self.session_mgr
        value = getattr(manager, "max_memory_length", None)  # v2.34.1 及更早
        if value is None:  # v2.34.2+
            try:
                value = manager.kira_config["bot_config"]["bot"]["max_memory_length"]
            except Exception:
                getter = getattr(manager, "_get_memory_limits", None)
                try:
                    value = getter()[0] if callable(getter) else None
                except Exception:
                    value = None
        try:
            return max(1, int(value or 10))
        except (TypeError, ValueError):
            return 10

    def _rounds_limit(self) -> int:
        """rounds 触发的轮数上限：配置优先，0 = 对齐框架窗口。

        trigger_rounds > 框架窗口时永远到不了（chunk_count 被窗口封顶），
        按窗口钳制，保证填了也一定能触发。
        """
        host = self._host_window()
        if self.merge_trigger_rounds > 0:
            if self.merge_trigger_rounds > host:
                if self.logger:
                    self.logger.warning(
                        "[MERGER] trigger_rounds=%d > 框架窗口 %d，按窗口钳制",
                        self.merge_trigger_rounds, host,
                    )
                return host
            return self.merge_trigger_rounds
        return host

    def _members_rounds_over(self, members: List[str]) -> bool:
        """任一成员会话磁盘轮数达到框架窗口（rounds 触发，防止框架直接截断丢信息）。"""
        if self.merge_trigger_mode not in ("rounds", "either"):
            return False
        from .memory_access import safe_session_meta

        limit = self._rounds_limit()
        for sid in members:
            try:
                if int(safe_session_meta(self.session_mgr, sid).get("chunk_count", 0)) >= limit:
                    return True
            except Exception:
                continue
        return False

    def _clamp_keep(self, keep: int) -> int:
        """钳制：keep 必须 < 框架窗口，否则重开后第一次 append 就会把
        融合头部摘要截掉（摘要丢失 + 前缀缓存逐轮失效）。与触发模式无关，始终生效。"""
        keep = max(1, int(keep or 1))
        cap = max(1, self._host_window() - 1)
        if keep > cap:
            if self.logger:
                self.logger.warning(
                    "[MERGER] keep=%d >= 框架窗口 %d，钳制为 %d 防止框架截断头部摘要",
                    keep, self._host_window(), cap,
                )
            keep = cap
        return keep

    def should_merge(self, sid: str) -> bool:
        return bool(self.resolver.resolve_group_id(sid))

    def _group_id(self, sid: str) -> str:
        return self.resolver.resolve_group_id(sid) or f"solo:{sid}"

    def _member_sids(self, current_sid: str) -> List[str]:
        raw = self.resolver.members_for_session(current_sid)
        if not raw:
            raw = [current_sid]
        return pick_member_sids(
            self.session_mgr,
            raw,
            current_sid=current_sid,
            max_sessions=self.max_merge_sessions,
            other_session_timeout=self.other_session_timeout,
            other_session_timeout_private=self.other_session_timeout_private,
            other_session_timeout_group=self.other_session_timeout_group,
        )

    def _build_raw_merged(
        self,
        current_sid: str,
        members: List[str],
        round_cap: Optional[int] = None,
    ) -> List[OpenAIMessage]:
        """构建合并视图（选择 + 排版）。

        选择（两种模式一致）：全局按时间竞争，保留最近 round_cap/
        max_merged_chunks 轮——当前会话无特权，谁新谁留。
        排版：
        - time：时间交错；
        - session_blocks：选出的轮按块重排——他人块按 sid 字典序在前、
          当前会话块恒在最后。新消息只追加到自己块尾部，他人沉默时
          前缀逐字节稳定，前缀缓存友好。
        """
        cap = max(int(round_cap or self.max_merged_chunks or 1), 1)
        per_sid = max(self.max_merged_chunks, 1)
        if self.merge_order_mode == "session_blocks" and len(members) > 1:
            return self.timeline.build(
                sids=members,
                max_chunks=cap,
                max_tokens=0,
                enable_trim=True,
                source_tag_mode=self.source_tag_mode,
                per_sid_max_chunks=per_sid,
                group_by_session=True,
                current_sid=current_sid,
            )
        return self.timeline.build(
            sids=members,
            max_chunks=self.max_merged_chunks,
            max_tokens=0,
            enable_trim=True,
            source_tag_mode=self.source_tag_mode,
            per_sid_max_chunks=per_sid,
        )

    def _maybe_peek(self, current_sid: str, msgs: List[OpenAIMessage]) -> List[OpenAIMessage]:
        if not (
            self.observe_pool
            and self.unmentioned_probability > 0
            and random.random() < self.unmentioned_probability
        ):
            return msgs
        peeks = self.observe_pool.sample_peek(
            current_sid=current_sid,
            max_messages=self.peek_max_messages,
            source_tag_mode=self.source_tag_mode,
        )
        for p in peeks:
            try:
                msgs.append(OpenAIMessage(role="user", content=p.get("content", "")))
            except Exception:
                pass
        if peeks:
            self._log("[MERGER] peek injected %d msgs for %s", len(peeks), current_sid)
        return msgs

    def build_merged_history(
        self,
        current_sid: str,
        summary_chunks: Optional[dict] = None,
        out_info: Optional[dict] = None,
        summary_texts: Optional[dict] = None,
        defer: Optional[list] = None,
    ) -> List[OpenAIMessage]:
        """
        流程：
        1. 拼合并历史（最多 max_merged_chunks 轮）
        2. 估 token；未超限 → 直接用
        3. 超限 → 仅此时可能 on_reset（减半/重置 keep），并：
           - soft：合并视图截到 keep 轮
           - hard：各 sid 磁盘重开 keep 轮 + 合并视图也截到 keep 轮
        keep 减半只发生在「确认超限且执行重开」时。

        summary_chunks: sid -> summary_chunk（重开前摘要，仅 hard 重开时写入）。
        out_info: 若传入 dict，hard 重开实际执行时回填 {"hard_reset_sids": [...]}。
        """
        group_id = self._group_id(current_sid)
        members = self._member_sids(current_sid)

        msgs = self._build_raw_merged(current_sid, members)
        tokens = count_messages_tokens(msgs, self.chars_per_token)
        tokens_over = (
            self.merge_trigger_mode in ("tokens", "either")
            and self.merge_token_limit > 0
            and tokens > self.merge_token_limit
        )
        rounds_over = self._members_rounds_over(members)
        over = tokens_over or rounds_over

        if not over:
            # 未超限：只保留 max_merged_chunks，绝不动 keep 状态
            self._still_over[group_id] = False
            msgs = apply_round_cap(msgs, self.max_merged_chunks)
        else:
            # 超限：是否允许本轮「正式重开」（更新 keep / 硬删）
            allow_reset = self._soft_state.should_check(group_id)
            if allow_reset:
                # 仅在真正重开时更新动态 keep；degrade 信号 =
                # 上次重开后视图仍超预算（比旧 30s 时间窗可靠）
                keep = self._soft_state.on_reset(
                    group_id, degrade=self._still_over.get(group_id, False)
                )
            else:
                # 检测间隔内：不减半，沿用当前 keep，仍截断合并视图
                keep = self._soft_state.current_keep(group_id)
            keep = self._clamp_keep(keep)

            if self.merge_reset_mode == "hard" and allow_reset:
                # 风暴守卫：只重置「轮数 > keep」的成员；全部已在 keep 内时
                # 跳过硬重开（否则空转重写记忆+重写摘要，白白毁掉前缀缓存）
                from .memory_access import safe_session_meta

                reset_members = []
                for _s in members:
                    try:
                        if int(safe_session_meta(self.session_mgr, _s).get("chunk_count", 0)) > keep:
                            reset_members.append(_s)
                    except Exception:
                        reset_members.append(_s)
                if not reset_members:
                    self._log(
                        "[MERGER hard] token=%d > %d 但所有成员已在 keep=%d 轮内，跳过硬重开",
                        tokens,
                        self.merge_token_limit,
                        keep,
                    )
                else:
                    self._log(
                        "[MERGER hard] token=%d > %d, hard-reset %d/%d members keep=%d",
                        tokens,
                        self.merge_token_limit,
                        len(reset_members),
                        len(members),
                        keep,
                    )
                    sub_summaries = (
                        {s: c for s, c in summary_chunks.items() if s in reset_members}
                        if summary_chunks
                        else None
                    )
                    # per-group 锁：与手动压缩重开互斥，避免并发双写
                    with self._get_reset_lock(group_id):
                        hard_reset_members(
                            self.session_mgr,
                            reset_members,
                            keep,
                            logger=self.logger,
                            summary_chunks=sub_summaries,
                            write_through=self.write_through,
                            defer=defer,
                        )
                    if out_info is not None:
                        out_info["hard_reset_sids"] = list(reset_members)
                    # 谱系 +1：让旧预热/后台结果在下一次收割时被拒绝
                    for _s in reset_members:
                        self._reset_gen[_s] = self._reset_gen.get(_s, 0) + 1
                    # 线程内同步累计摘要存储：即使调用方超时（to_thread 不可取消），
                    # 磁盘与 store 也保持一致（未生成摘要的成员保留旧累计 store）
                    if summary_texts is not None:
                        try:
                            self._update_store_after_reset(
                                reset_members,
                                {s: (summary_texts.get(s) or "") for s in reset_members},
                            )
                        except Exception:
                            pass
                msgs = self._build_raw_merged(current_sid, members)
            elif self.merge_reset_mode == "soft" and allow_reset:
                self._log(
                    "[MERGER soft] token=%d > %d, soft-reset keep=%d group=%s",
                    tokens,
                    self.merge_token_limit,
                    keep,
                    group_id,
                )
            else:
                self._log(
                    "[MERGER] token=%d > %d, apply keep=%d (no keep-halve this turn)",
                    tokens,
                    self.merge_token_limit,
                    keep,
                )

            # soft / hard 统一：合并视图轮数收到 keep（与 ADS 保留轮一致）
            if self.merge_order_mode == "session_blocks":
                # 全局选择 + 分块排版：按 keep 重建（选择截断在重排之前）
                msgs = self._build_raw_merged(current_sid, members, round_cap=keep)
            else:
                msgs = apply_round_cap(msgs, keep)
            # 硬重开写入的摘要在触发本轮也应可见：
            # 轮数截断从尾部保留，首条摘要 chunk 可能被截掉，这里补回（防重）
            if summary_chunks:
                prepend = []
                for _sid, chunk in (summary_chunks or {}).items():
                    for d in chunk or []:
                        c = str(d.get("content", "") or "")
                        if c and not any(
                            c in str(getattr(m, "content", "") or "") for m in msgs
                        ):
                            prepend.append(OpenAIMessage(role="user", content=c))
                if prepend:
                    msgs = prepend + list(msgs)
            tokens_after = count_messages_tokens(msgs, self.chars_per_token)
            # 记录截断后视图是否仍超预算：驱动下次重开降级 keep（5→2→1 收敛）
            self._still_over[group_id] = (
                self.merge_token_limit > 0 and tokens_after > self.merge_token_limit
            )
            if self._still_over[group_id]:
                self._log(
                    "[MERGER] 视图截到 keep=%d 后 token≈%d 仍超 %d，下次重开将降级 keep",
                    keep,
                    tokens_after,
                    self.merge_token_limit,
                )
            self._log(
                "[MERGER] after reset view: keep=%d msgs=%d token≈%d mode=%s",
                keep,
                len(msgs),
                tokens_after,
                self.merge_reset_mode,
            )

        msgs = self._maybe_peek(current_sid, msgs)
        self._log(
            "[MERGER] built sid=%s mode=%s members=%d msgs=%d",
            current_sid,
            self.merge_reset_mode,
            len(members),
            len(msgs),
        )
        return msgs

    def preview(self, current_sid: str, limit: int = 30) -> str:
        members = self._member_sids(current_sid)
        # 走与实际合并相同的构建路径（session_blocks 按块截断），预览即所见
        msgs = self._build_raw_merged(current_sid, members)
        lines = []
        for i, m in enumerate(msgs[:limit]):
            c = m.content if isinstance(m.content, str) else str(m.content)
            if c and len(c) > 160:
                c = c[:160] + "..."
            extra = ""
            if m.role == "assistant" and getattr(m, "tool_calls", None):
                extra = f" tool_calls={len(m.tool_calls)}"
            if m.role == "tool":
                extra = f" id={getattr(m, 'tool_call_id', '')}"
            lines.append(f"[{i}] {m.role}{extra}: {c}")
        if len(msgs) > limit:
            lines.append(f"... total {len(msgs)} messages")
        return "\n".join(lines) if lines else "(empty)"

    @staticmethod
    def _role_of(msg) -> Optional[str]:
        if isinstance(msg, dict):
            return msg.get("role")
        return getattr(msg, "role", None)

    def _build_apply_result(
        self,
        event,
        req_messages: List,
        summary_chunks: Optional[dict] = None,
        out_info: Optional[dict] = None,
        summary_texts: Optional[dict] = None,
        defer_q: Optional[list] = None,
    ) -> Optional[dict]:
        """线程区：只读合并视图并产出「待应用到 req」的纯数据，**不触碰 req**。

        超时后线程仍会跑完，但因为没有改 req，不会污染正在执行的请求；
        调用方在事件循环里成功 await 后才把结果应用到 req。
        """
        if defer_q is None:
            defer_q = []
        t0 = time.perf_counter()
        sid = getattr(event, "sid", None) or ""
        if not sid or not self.should_merge(sid):
            return None

        merged = self.build_merged_history(
            sid,
            summary_chunks=summary_chunks,
            out_info=out_info,
            summary_texts=summary_texts,
            defer=defer_q,
        )

        # 保留高优先级插件注入的请求级摘要（ADS/reboot 的 marker 头）。
        preserved = []
        for m in list(req_messages or []):
            c = getattr(m, "content", None)
            if isinstance(c, str) and c.startswith(SUMMARY_MARKER):
                preserved.append(m)

        systems = []
        for m in list(req_messages or []):
            if self._role_of(m) == "system":
                if isinstance(m, OpenAIMessage):
                    systems.append(m)
                elif isinstance(m, dict):
                    try:
                        systems.append(OpenAIMessage(**m))
                    except Exception:
                        pass
                else:
                    systems.append(m)

        return {
            "sid": sid,
            "t0": t0,
            "merged": list(merged),
            "preserved": preserved,
            "systems": systems,
        }

    def _apply_result_to_request(self, req: LLMRequest, event, result: dict) -> bool:
        """事件循环区：把线程区产出的合并结果应用到 req（含原生媒体预检/锚点提示）。"""
        sid = result.get("sid", "")
        t0 = result.get("t0", time.perf_counter())
        merged = result.get("merged") or []
        preserved = result.get("preserved") or []
        systems = result.get("systems") or []

        req.messages.clear()
        req.messages.extend(list(systems) + list(merged))
        if preserved:
            existing = {str(getattr(m, "content", "") or "") for m in req.messages}
            add = [
                m for m in preserved
                if str(getattr(m, "content", "") or "") not in existing
            ]
            if add:
                # 摘要是最早的上下文，放最前面；让 reboot 等插件仍能识别 marker 头
                req.messages[:0] = add

        # -- precheck native media ref file existence -------------------------
        # If a kira_image_ref file was cleaned up by the framework,
        # resolve_media_reference raises ValueError -> agent_executor
        # does NOT catch it -> coroutine crashes -> update_memory never
        # called -> KSM group lock leaks -> whole merge group stuck forever.
        # We precheck here and replace stale refs with plain text.
        native_total = 0
        native_stale = 0
        for msg in req.messages:
            content = getattr(msg, "content", None)
            if not isinstance(content, list):
                continue
            for i, part in enumerate(content):
                if isinstance(part, dict) and part.get("type") == "kira_image_ref":
                    native_total += 1
                    rel_path = str(part.get("path", "") or "")
                    if not rel_path:
                        content[i] = {"type": "text", "text": "[Image removed: empty ref path]"}
                        native_stale += 1
                    else:
                        full = (get_data_path() / rel_path).resolve()
                        if not full.is_file():
                            content[i] = {"type": "text", "text": "[Image removed: original cleaned up]"}
                            native_stale += 1

        if native_total > 0 and self.logger:
            self.logger.info(
                "[MERGER] native media refs: total=%d stale=%d replaced sid=%s",
                native_total, native_stale, sid,
            )

        inject_window_anchor(
            req,
            event,
            self.window_anchor_prompt,
            enabled=self.enable_window_anchor,
        )

        self._log(
            "[MERGER] applied sid=%s msgs=%d elapsed=%.3fs native_refs=%d(%d stale)",
            sid,
            len(req.messages),
            time.perf_counter() - t0,
            native_total,
            native_stale,
        )
        return True

    def _merge_timeout(self) -> float:
        """soft 用配置值；hard 至少 8s（磁盘重开更慢）。"""
        base = float(self.merge_build_timeout_sec or 5.0)
        if self.merge_reset_mode == "hard":
            return max(base, 8.0)
        return max(1.0, base)


    # ── 持续后台压缩 ───────────────────────────────────────────────

    @staticmethod
    def _locate_anchor(msgs: List[dict], anchor: List[str]) -> int:
        """定位旧覆盖终点在 msgs 中的下标；找不到返回 -1。

        优先按"最后两条"指纹连续匹配（降低重复内容误配），
        退化时按最后一条指纹匹配。
        """
        if not msgs or not anchor:
            return -1
        fps = [message_fingerprint(m) for m in msgs]
        if len(anchor) >= 2:
            for i in range(len(fps) - 2, -1, -1):
                if fps[i] == anchor[0] and fps[i + 1] == anchor[1]:
                    return i + 1
        for i in range(len(fps) - 1, -1, -1):
            if fps[i] == anchor[-1]:
                return i
        return -1

    def _delta_after_anchor(
        self, pend, dropped: List[dict], rest: Optional[List[dict]] = None
    ) -> Tuple[List[dict], bool]:
        """旧覆盖锚点之后、尚未覆盖的 dropped 部分（dropped 为记忆前缀）。

        返回 (delta, covered)：
        - covered=False：锚点已离开记忆/谱系异常 → 调用方按保守处理；
        - 锚点位于 dropped 尾部之后（覆盖已越过 dropped）→ delta 为空；
        - 提供 rest（含保留区的完整记忆）时能正确区分“覆盖越过 dropped”
          与“锚点丢失”，未提供时仅按 dropped 定位。
        """
        anchor = (pend or {}).get("anchor") or []
        if not anchor:
            return list(dropped), False
        msgs = rest if rest is not None else dropped
        pos = self._locate_anchor(msgs, anchor)
        if pos < 0:
            return list(dropped), False
        if pos >= len(dropped):
            return [], True
        return list(dropped[pos + 1:]), True

    def _preheat_has_consumer(self) -> bool:
        """预热结果的消费方：hard 模式自动重开 或 启用的手动压缩重开命令。"""
        return self.merge_reset_mode == "hard" or self.reset_command_enabled

    def _should_compress_continuously(self, sid: str) -> bool:
        """当前会话是否已超过阈值，需要启动持续后台压缩。"""
        if self.preheat_ratio <= 0 or self.summarize_mode == "off" or not self.session_mgr:
            return False
        if not self._preheat_has_consumer():
            # 无消费方（soft 且 /resum 未启用）时不启动预热，避免空转开销
            return False
        from .memory_access import safe_fetch_memory, safe_session_meta

        if self.merge_trigger_mode in ("rounds", "either"):
            meta = safe_session_meta(self.session_mgr, sid)
            rounds = int(meta.get("chunk_count", 0))
            rounds_limit = self._rounds_limit()
            if rounds_limit > 0 and rounds >= rounds_limit * self.preheat_ratio:
                return True
        if self.merge_trigger_mode in ("tokens", "either"):
            flat = safe_fetch_memory(self.session_mgr, sid) or []
            # 与 build_merged_history 使用同一计数口径（含 reasoning/list/tool_calls）
            total = count_messages_tokens(flat, self.chars_per_token)
            if self.merge_token_limit > 0 and total >= self.merge_token_limit * self.preheat_ratio:
                return True
        return False

    def _schedule_continuous_compression(self, sid: str):
        """启动或维持后台持续压缩任务。"""
        if self.preheat_ratio <= 0 or self.summarize_mode == "off":
            return
        if not self._preheat_has_consumer():
            return
        task = self._preheat_tasks.get(sid)
        if task is not None and not task.done():
            return
        self._preheat_tasks[sid] = asyncio.create_task(self._continuous_compress_run(sid))

    async def _continuous_compress_run(self, sid: str):
        """持续后台压缩：增量追加新 dropped 消息，避免每轮都重算整段历史。

        只读记忆 + LLM 调用，绝不写会话记忆；失败静默，下一轮继续。
        思路借鉴 CCS：把累计摘要拆成片段列表，优先两两 pair merge，落单先拼接；
        触发重开时直接拿当前 final 用，后台再慢慢把拼接部分改写成合并版。
        """
        try:
            async with self._preheat_sem:
                if self.session_mgr is None:
                    return
                captured_gen = self._reset_gen.get(sid, 0)
                # 双世代：本任务是异步入口，按镜像契约先预热再读
                # （3.0 读 SessionMirror；2.x 直通 no-op）。
                # 否则后台/预热路径会读到空或过期镜像 ⇒ dropped=空 ⇒ 摘要永远不生成。
                from .session_mirror import refresh_mirror
                await refresh_mirror(self.session_mgr, force=True, sids=[sid])
                parts = read_reset_parts(self.session_mgr, sid, self.merge_keep_turns)
                head_text = parts.get("head_text", "")
                dropped = parts.get("dropped", [])
                if not dropped:
                    self._preheat_pending.pop(sid, None)
                    return
                # 完整记忆（含保留区）用于锚点定位：dropped 恒为其前缀
                rest = [m for c in parts.get("chunks", []) for m in c]
                group_id = self._group_id(sid)
                base = self._resolve_base(sid, group_id, head_text)
                eff = self._effective_dropped(head_text, dropped, base)
                fp = dropped_fingerprint(eff)
                pending = self._preheat_pending.get(sid)

                # 已是最新：无需再压缩；append_then_merge 可趁机推进后台合并
                if pending and pending.get("fp") == fp and (pending.get("base") or "") == (base or ""):
                    if self.continuous_merge_strategy == "append_then_merge":
                        if len(pending.get("parts", [])) > 1:
                            self._schedule_background_merge(sid)
                    return

                # 判断能否增量：base 一致且旧覆盖锚点仍可定位。
                # 锚点对齐（而非按长度切）保证框架原生窗口滑动时同样成立，
                # 避免每轮全量重压缩整段历史。
                is_incremental = False
                prev_parts = []
                delta_input = eff
                if pending and (pending.get("base") or "") == (base or ""):
                    pos = self._locate_anchor(rest, pending.get("anchor") or [])
                    if pos >= 0:
                        if pos + 1 >= len(dropped):
                            return  # 已覆盖到 dropped 尾部，无新增内容
                        is_incremental = True
                        prev_parts = list(pending.get("parts", []))
                        delta_input = dropped[pos + 1:]

                delta = await summarize_history(
                    self.ctx,
                    sid,
                    delta_input,
                    model_id=self.summarize_model,
                    prompt_template=self.summarize_prompt_template,
                    timeout_sec=self.summarize_timeout_sec,
                    max_input_chars=self.summarize_max_input_chars,
                    max_output_chars=self.summarize_max_output_chars,
                    logger=self.logger,
                    enable_detail_log=self.enable_summary_logging,
                    preprocess_tools=self.preprocess_tools,
                    tool_max_chars=self.tool_max_chars,
                )
                if not delta:
                    return
                if self._reset_gen.get(sid, 0) != captured_gen:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info(
                            "[摘要调试] [持续压缩] %s 谱系已变更，丢弃旧结果", sid
                        )
                    return

                delta = delta.strip()
                parts_list = list(prev_parts) if is_incremental else []
                if not is_incremental and base.strip():
                    parts_list.append(base.strip())
                parts_list.append(delta)

                # 按策略做 pair merge
                if self.continuous_merge_strategy == "immediate":
                    # 尽量合并到只剩一个片段
                    parts_list = await self._pair_merge_parts(
                        sid, parts_list, max_attempts=0, timeout=self.background_merge_timeout_sec
                    )
                elif self.continuous_merge_strategy == "append_then_merge":
                    # 每轮最多合并一对，避免单次任务过重；落单交给后台
                    parts_list = await self._pair_merge_parts(
                        sid, parts_list, max_attempts=1, timeout=self.background_merge_timeout_sec
                    )

                final = self._concat_parts(parts_list)

                # 兜底：拼接/混合版过长时自压缩或截断
                if self.continuous_merge_strategy in ("append_then_merge", "append_only"):
                    if len(final) > self.max_concat_summary_chars:
                        if self.concat_overflow_strategy == "truncate_fifo":
                            parts_list = self._truncate_parts(parts_list)
                            final = self._concat_parts(parts_list)
                        elif self.concat_overflow_strategy == "self_compress":
                            self._schedule_self_compress(sid)

                if self._reset_gen.get(sid, 0) != captured_gen:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info(
                            "[摘要调试] [持续压缩] %s 谱系已变更，不写入 pending", sid
                        )
                    return
                self._preheat_pending[sid] = {
                    "fp": fp,
                    "final": final,
                    "base": base,
                    "compressed_len": len(dropped),
                    "anchor": covered_anchor(dropped),
                    "parts": parts_list,
                    "background_tries": 0,
                    "gen": captured_gen,
                }

                if self.continuous_merge_strategy == "append_then_merge" and len(parts_list) > 1:
                    self._schedule_background_merge(sid)

                if self.enable_summary_logging and self.logger:
                    self.logger.info(
                        "[摘要调试] [持续压缩] %s 摘要已更新 (%d 字符, %s, 策略=%s, 片段=%d)",
                        sid,
                        len(final),
                        "增量" if is_incremental else "全量",
                        self.continuous_merge_strategy,
                        len(parts_list),
                    )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if self.enable_summary_logging and self.logger:
                self.logger.info("[摘要调试] [持续压缩] %s 异常（静默）: %s", sid, e)
        finally:
            # 自检清理：仅当注册表仍指向本任务时摘除（收割方超时后不再代删）
            if self._preheat_tasks.get(sid) is asyncio.current_task():
                self._preheat_tasks.pop(sid, None)

    def _concat_parts(self, parts):
        """把摘要片段列表拼接成最终文本（过滤空片段）。"""
        return "\n".join(p.strip() for p in parts if p and p.strip())

    async def _merge_two(self, sid, a, b, timeout=None):
        """合并两个摘要片段；失败返回 None。"""
        a = (a or "").strip()
        b = (b or "").strip()
        if not a:
            return b or None
        if not b:
            return a or None
        return await merge_summaries(
            self.ctx,
            sid,
            a,
            b,
            model_id=self.summarize_model,
            prompt_template=self.merge_prompt_template,
            timeout_sec=timeout if timeout is not None else self.background_merge_timeout_sec,
            logger=self.logger,
            enable_detail_log=self.enable_summary_logging,
        )

    async def _pair_merge_parts(self, sid, parts, max_attempts=0, timeout=None):
        """对片段列表做相邻 pair merge。

        max_attempts=0 表示一直合到只剩一个或失败为止；>0 表示最多合并这么对。
        优先合并总长度最小的一对，降低单次 LLM 输入规模。
        """
        parts = [p.strip() for p in parts if p and p.strip()]
        if len(parts) <= 1:
            return parts
        attempts = 0
        limit = max_attempts if max_attempts > 0 else len(parts) * 2
        while len(parts) > 1 and attempts < limit:
            best_i = -1
            best_len = None
            for i in range(len(parts) - 1):
                pair_len = len(parts[i]) + len(parts[i + 1])
                if best_len is None or pair_len < best_len:
                    best_len = pair_len
                    best_i = i
            if best_i < 0:
                break
            merged = await self._merge_two(sid, parts[best_i], parts[best_i + 1], timeout)
            if not merged:
                break
            parts = parts[:best_i] + [merged.strip()] + parts[best_i + 2:]
            attempts += 1
        return parts

    def _truncate_parts(self, parts):
        """丢弃最旧的片段，直到拼接长度低于阈值。"""
        parts = [p.strip() for p in parts if p and p.strip()]
        while len(self._concat_parts(parts)) > self.max_concat_summary_chars and len(parts) > 1:
            parts = parts[1:]
        return parts

    async def _write_summary_head_safe(
        self, sid: str, expected_head: str, final: str, *, check_head: bool = True
    ):
        """在框架写锁内「读 → 头部校验 → 写回」。返回 (applied, head_now)。

        3.5.x 起用 sm_transform_chunks 在框架 _write_lock 内一次完成读-改-写，
        框架 update_memory 追加的新回合不会被旧快照覆盖；旧版/2.x 走兼容路径。
        """
        sm = self.session_mgr
        if not final or not sm:
            return False, ""

        def _transform(chunks):
            head_now = ""
            if chunks and is_summary_chunk(chunks[0]):
                head_now = extract_summary_text(
                    str(chunks[0][0].get("content", "") or "")
                )
            if check_head and (head_now or "").strip() != (expected_head or "").strip():
                return None, (False, head_now)
            summary_msg = build_summary_chunk(final)[0]
            if chunks and is_summary_chunk(chunks[0]):
                new_chunks = [[summary_msg] + list(chunks[0][1:])] + [list(c) for c in chunks[1:]]
            elif chunks:
                new_chunks = [[summary_msg] + list(chunks[0])] + [list(c) for c in chunks[1:]]
            else:
                new_chunks = [[summary_msg]]
            # 摘要文本未变化：不写盘
            if new_chunks == chunks:
                return None, (True, head_now)
            return new_chunks, (True, head_now)

        return await sm_transform_chunks(sm, sid, _transform)

    async def _replace_summary_in_memory(self, sid, old_final, new_final, group_id):
        """如果框架记忆头部仍是 old_final，则替换为 new_final。"""
        if not new_final or not self.session_mgr:
            return False
        try:
            async with self._async_reset_lock(group_id):
                applied, _head_now = await self._write_summary_head_safe(
                    sid, old_final, new_final
                )
            if not applied:
                return False
            self._update_store_after_reset([sid], {sid: new_final})
            if self.logger:
                self.logger.info(
                    "[MERGER summary] 后台合并替换摘要 sid=%s (%d -> %d 字符)",
                    sid, len(old_final), len(new_final)
                )
            return True
        except Exception:
            if self.logger:
                self.logger.exception("[MERGER summary] 后台替换失败 sid=%s", sid)
            return False

    def _schedule_background_merge(self, sid, delay=0.0):
        """安排后台合并/自压缩任务；同一 sid 同时只跑一个。"""
        task = self._background_merge_tasks.get(sid)
        if task is not None and not task.done():
            return
        pending = self._preheat_pending.get(sid)
        if pending and pending.get("background_tries", 0) >= self.background_merge_max_retries:
            return

        async def _run():
            if delay > 0:
                await asyncio.sleep(delay)
            await self._run_background_merge(sid)

        self._background_merge_tasks[sid] = asyncio.create_task(_run())

    async def _run_background_merge(self, sid):
        """后台把拼接/混合版逐步 pair merge；成功则替换框架记忆中的摘要。"""
        try:
            async with self._preheat_sem:
                pending = self._preheat_pending.get(sid)
                if not pending:
                    return
                parts = list(pending.get("parts", []))
                old_final = pending.get("final") or self._concat_parts(parts)

                # 如果只剩一个片段但超长，尝试自压缩
                if len(parts) <= 1:
                    if len(old_final) > self.max_concat_summary_chars and self.concat_overflow_strategy == "self_compress":
                        compressed = await self_compress_summary(
                            self.ctx,
                            sid,
                            old_final,
                            model_id=self.summarize_model,
                            prompt_template=self.self_compress_prompt_template,
                            timeout_sec=self.background_merge_timeout_sec,
                            logger=self.logger,
                            enable_detail_log=self.enable_summary_logging,
                        )
                        if compressed:
                            pending["parts"] = [compressed.strip()]
                            pending["final"] = compressed.strip()
                            self._preheat_pending[sid] = pending
                            if self.replace_concat_after_merge:
                                await self._replace_summary_in_memory(
                                    sid, old_final, compressed.strip(), self._group_id(sid)
                                )
                    return

                new_parts = await self._pair_merge_parts(
                    sid, parts, max_attempts=0, timeout=self.background_merge_timeout_sec
                )
                new_final = self._concat_parts(new_parts)
                if new_final != old_final:
                    pending["parts"] = new_parts
                    pending["final"] = new_final
                    pending["background_tries"] = 0
                    self._preheat_pending[sid] = pending
                    if self.replace_concat_after_merge:
                        await self._replace_summary_in_memory(
                            sid, old_final, new_final, self._group_id(sid)
                        )
                    # 还有片段未合并，继续安排下一轮
                    if len(new_parts) > 1:
                        self._schedule_background_merge(
                            sid, delay=self.background_merge_retry_interval_sec
                        )
                else:
                    # 没进展，计一次重试
                    pending["background_tries"] = pending.get("background_tries", 0) + 1
                    self._preheat_pending[sid] = pending
                    if pending["background_tries"] < self.background_merge_max_retries:
                        self._schedule_background_merge(
                            sid, delay=self.background_merge_retry_interval_sec
                        )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if self.enable_summary_logging and self.logger:
                self.logger.info("[摘要调试] [后台合并] %s 异常（静默）: %s", sid, e)
            # 失败也重试
            pending = self._preheat_pending.get(sid)
            if pending:
                pending["background_tries"] = pending.get("background_tries", 0) + 1
                self._preheat_pending[sid] = pending
                if pending["background_tries"] < self.background_merge_max_retries:
                    self._schedule_background_merge(
                        sid, delay=self.background_merge_retry_interval_sec
                    )
        finally:
            if self._background_merge_tasks.get(sid) is asyncio.current_task():
                self._background_merge_tasks.pop(sid, None)

    def _schedule_self_compress(self, sid):
        """安排对过长拼接版的后台自压缩。"""
        task = self._background_merge_tasks.get(sid)
        if task is not None and not task.done():
            return
        async def _run():
            await self._run_self_compress(sid)
        self._background_merge_tasks[sid] = asyncio.create_task(_run())

    async def _run_self_compress(self, sid):
        """对超长 final 做 LLM 自压缩。"""
        try:
            async with self._preheat_sem:
                pending = self._preheat_pending.get(sid)
                if not pending:
                    return
                old_final = pending.get("final") or ""
                if len(old_final) <= self.max_concat_summary_chars:
                    return
                compressed = await self_compress_summary(
                    self.ctx,
                    sid,
                    old_final,
                    model_id=self.summarize_model,
                    prompt_template=self.self_compress_prompt_template,
                    timeout_sec=self.background_merge_timeout_sec,
                    logger=self.logger,
                    enable_detail_log=self.enable_summary_logging,
                )
                if compressed:
                    compressed = compressed.strip()
                    pending["parts"] = [compressed]
                    pending["final"] = compressed
                    self._preheat_pending[sid] = pending
                    if self.replace_concat_after_merge:
                        await self._replace_summary_in_memory(
                            sid, old_final, compressed, self._group_id(sid)
                        )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if self.enable_summary_logging and self.logger:
                self.logger.info("[摘要调试] [自压缩] %s 异常（静默）: %s", sid, e)
        finally:
            if self._background_merge_tasks.get(sid) is asyncio.current_task():
                self._background_merge_tasks.pop(sid, None)

    async def post_reply_continuous_compress(self, current_sid: str):
        """每次回复后检查当前合并组成员是否需要继续后台压缩。"""
        if self.preheat_ratio <= 0 or self.summarize_mode == "off" or not self.session_mgr:
            return
        try:
            members = self._member_sids(current_sid)
            for sid in members:
                if self._should_compress_continuously(sid):
                    self._schedule_continuous_compression(sid)
        except Exception:
            pass

    async def _harvest_continuous_compression(
        self, sid: str, timeout: Optional[float] = None
    ) -> Optional[dict]:
        """sync 路径：等待并收割持续后台压缩结果。

        返回 pending dict 或 None；调用方负责 fp/base 校验。
        """
        timeout = timeout if timeout is not None else self.sync_wait_timeout
        task = self._preheat_tasks.get(sid)
        if task is not None:
            if not task.done():
                if timeout <= 0:
                    return self._preheat_pending.get(sid)
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # 超时只是调用方等不及：任务仍在跑，保留注册防止下次调度
                    # 再起一个同 sid 叠加（重复 LLM 费用）；任务完成后自行清理
                    return self._preheat_pending.get(sid)
            # 任务已完成：仅当注册表仍指向它时才摘除（防误删后继任务）
            if self._preheat_tasks.get(sid) is task:
                self._preheat_tasks.pop(sid, None)
        # 任务已完成/已自摘时 pending 仍可能有效：不再因“无在跑任务”直接丢弃，
        # 由调用方 _preheat_status 做谱系/锚点校验
        return self._preheat_pending.get(sid)

    def _preheat_status(
        self,
        sid: str,
        dropped: List[dict],
        head_text: str,
        group_id: str,
        expected_gen: Optional[int] = None,
    ) -> Tuple[Optional[str], Optional[List[dict]]]:
        """校验 preheat_pending 是否可用，返回 (final, delta_dropped)。

        - 谱系校验：pending.base 与当前 base 一致（store 未换代）才可用；
        - 覆盖校验：按内容锚点定位旧覆盖终点，锚点之后、已进入 dropped 的
          新增消息 = delta_dropped（仍需补写的部分）；锚点缺失时保守按
          全量 dropped 处理（宁可多写一段，不可丢内容）。
        返回 (None, None) 表示不可用。
        """
        pending = self._preheat_pending.get(sid)
        if not pending:
            return None, None
        gen_expected = self._reset_gen.get(sid, 0) if expected_gen is None else expected_gen
        if pending.get("gen") is not None and pending.get("gen") != gen_expected:
            return None, None
        final = pending.get("final")
        if not final:
            return None, None
        base = self._resolve_base(sid, group_id, head_text)
        if (pending.get("base") or "") != (base or ""):
            return None, None
        delta, covered = self._delta_after_anchor(pending, dropped)
        if not covered and self.enable_summary_logging and self.logger:
            self.logger.info(
                "[摘要调试] 收割 %s 锚点已离开当前 dropped，按全量 delta 保守补写", sid
            )
        return final, delta

    async def _harvest_for_group_sync(
        self,
        dropped_map: dict,
        group_id: str,
        head_map: Optional[dict] = None,
        timeout: Optional[float] = None,
    ) -> Tuple[dict, dict, dict]:
        """sync 模式：并发收割各成员持续压缩结果。

        返回 (finals, missing, deltas)：
        - finals：收割命中的摘要（sid -> 文本）；
        - missing：未就绪成员（sid -> 全量 dropped），由调用方决定 sync/async 生成；
        - deltas：收割命中但锚点后仍有新增的成员（sid -> 仅新增部分），
          由调用方在重开后调度 async 补写（base=已写入的收割摘要）。
        未就绪的成员：
        - immediate：fallback 现场生成（仍可能阻塞 LLM）
        - append_then_merge / append_only：不现场生成，由调用方调度 async/后台补写
        """
        head_map = head_map or {}
        timeout = timeout if timeout is not None else self.sync_wait_timeout
        sids = list(dropped_map.keys())
        raw_results = await asyncio.gather(
            *[self._harvest_continuous_compression(sid, timeout=timeout) for sid in sids],
            return_exceptions=True,
        )
        finals: dict = {}
        missing: dict = {}
        deltas: dict = {}
        for sid, raw in zip(sids, raw_results):
            if isinstance(raw, dict):
                final, delta = self._preheat_status(
                    sid, dropped_map[sid], head_map.get(sid, ""), group_id
                )
                if final:
                    finals[sid] = final
                    if delta:
                        # 锚点之后仍有新增：调用方在重开后调度 async 补写
                        deltas[sid] = delta
                    elif self.continuous_merge_strategy == "append_then_merge":
                        # append_then_merge 保留 pending 供后台继续合并拼接部分
                        pending = self._preheat_pending.get(sid)
                        parts = list(pending.get("parts", [])) if pending else []
                        if len(parts) > 1:
                            self._schedule_background_merge(sid)
                    else:
                        self._preheat_pending.pop(sid, None)
                    if self.enable_summary_logging and self.logger:
                        self.logger.info(
                            "[摘要调试] sync 收割 %s 持续压缩摘要 (delta=%d)",
                            sid,
                            len(delta),
                        )
                    continue
            missing[sid] = dropped_map[sid]
        if missing and self.continuous_merge_strategy == "immediate":
            more = await self._summarize_members(
                missing, group_id, head_map, preprocess=self.preprocess_in_sync
            )
            finals.update(more)
            # 现场生成成功的成员不再是"未就绪"，否则 apply_to_request 会再排一次 async 补写（重复摘要）
            for _k in more:
                missing.pop(_k, None)
        return finals, missing, deltas

    async def _write_summary_to_memory(self, sid: str, final: str, group_id: str):
        """将已生成的累计摘要写回会话记忆首部（带重开锁）。"""
        if not final or not self.session_mgr:
            return
        try:
            async with self._async_reset_lock(group_id):
                # 硬重开（async 模式）已剥掉旧摘要头，此处期望头部为空；
                # 若期间被其它写者（ADS/reboot/另一轮）写入摘要头则拒绝覆盖。
                applied, _head_now = await self._write_summary_head_safe(
                    sid, "", final, check_head=True
                )
            if not applied:
                return
            self._update_store_after_reset([sid], {sid: final})
            if self.logger:
                self.logger.info("[MERGER summary] async summary written for %s", sid)
        except Exception:
            if self.logger:
                self.logger.exception("[MERGER summary] async write failed sid=%s", sid)

    # ── 硬重开前摘要 ─────────────────────────────────────────

    def _estimate_group_tokens(self, members: List[str]) -> int:
        """
        只读粗估合并组 token（近似 _build_raw_merged 的输入量）。
        与真实构建存在偏差，仅用于决定「要不要提前生成摘要」；
        偏差最坏结果 = 多/少一次摘要调用，不影响重开正确性。
        """
        from .memory_access import safe_fetch_memory

        total = 0
        per_sid = max(self.max_merged_chunks, 1)
        for sid in members:
            try:
                flat = safe_fetch_memory(self.session_mgr, sid, max_chunks=per_sid)
            except Exception:
                continue
            # 与真实合并视图同一口径（含 reasoning/list/tool_calls），
            # 避免「预检不超限、apply 却超限」导致无摘要硬重开。
            total += count_messages_tokens(flat, self.chars_per_token)
        return total

    def precheck_hard_reset(self, current_sid: str) -> Optional[dict]:
        """
        只读预检：本轮 apply 是否大概率触发 hard 重开。
        是 → 返回 {"keep": int, "dropped_map": {sid: dropped_flat},
        "head_map": {sid: 旧头部摘要正文}}；否 → None。
        不更新 SoftResetState（真正的状态更新仍在 build_merged_history 内）。
        """
        if self.merge_reset_mode != "hard" or self.summarize_mode == "off":
            return None
        group_id = self._group_id(current_sid)
        if not self._soft_state.peek_should_check(group_id):
            return None
        members = self._member_sids(current_sid)
        # 双触发预检：tokens 估算超限 或 成员磁盘轮数达框架窗口
        tokens_over = (
            self.merge_trigger_mode in ("tokens", "either")
            and self.merge_token_limit > 0
            and self._estimate_group_tokens(members) > self.merge_token_limit
        )
        if not tokens_over and not self._members_rounds_over(members):
            return None
        # 与 apply 侧 on_reset 使用同一降级信号，且同样套 keep 钳制，
        # 保证「生成摘要的 keep」与「实际重开的 keep」一致（否则多丢弃的轮次
        # 既未被保留也未被摘要）
        keep = self._clamp_keep(
            self._soft_state.peek_reset_keep(
                group_id, degrade=self._still_over.get(group_id, False)
            )
        )
        dropped_map = {}
        head_map = {}
        for sid in members:
            parts = read_reset_parts(self.session_mgr, sid, keep)
            if parts["dropped"]:
                dropped_map[sid] = parts["dropped"]
            if parts["head_text"]:
                head_map[sid] = parts["head_text"]
        if not dropped_map:
            return None
        return {"keep": keep, "dropped_map": dropped_map, "head_map": head_map}

    # ── 累计摘要辅助 ─────────────────────────────────────────

    def _session_has_messages(self, sid: str) -> bool:
        """会话除可能的摘要头外是否仍有其它消息（用于截断保活判定）。"""
        try:
            # 双世代只读：2.x 直读 chat_memory；3.0 走 SessionMirror。
            # ⚠️ 不得直读 session_mgr.chat_memory —— 3.0 无该属性，会恒判 False
            #    （截断保活判定被带偏）。
            from .memory_access import safe_read_memory
            mem = safe_read_memory(self.session_mgr, sid) or []
            if not mem:
                return False
            if len(mem) > 1:
                return True
            first = mem[0]
            return isinstance(first, list) and len(first) > 1
        except Exception:
            return True

    def _resolve_base(
        self, sid: str, group_id: str, head_text: str, preserve_store: bool = False
    ) -> str:
        """累计 base：store 与记忆头部对账；非累积模式仅降级窗口复用（旧语义）。

        preserve_store：调用方已知本会话刚被硬重开写过（镜像可能刚被 invalidate），
        即使镜像暂时读不到内容也不能据此 pop 掉累计摘要 store。
        """
        if self.cumulative_summary and self.summary_store is not None:
            has_msgs = True if preserve_store else self._session_has_messages(sid)
            return self.summary_store.sync_with_head(
                sid, head_text, session_has_messages=has_msgs
            )
        now = time.time()
        last_reset = self._soft_state._last_reset.get(group_id, 0)
        half_window = (
            self._soft_state.check_interval / 2
            if self._soft_state.check_interval > 0
            else 30.0
        )
        if last_reset and (now - last_reset) < half_window:
            return head_text or ""
        return ""

    async def _cap_summary(self, sid: str, text: str) -> str:
        """累计摘要超输出上限：先 LLM 自压缩，失败则硬截断。"""
        cap = self.summarize_max_output_chars
        text = (text or "").strip()
        if not text or cap <= 0 or len(text) <= cap:
            return text
        compressed = await self_compress_summary(
            self.ctx,
            sid,
            text,
            model_id=self.summarize_model,
            prompt_template=self.self_compress_prompt_template,
            timeout_sec=self.merge_timeout_sec,
            logger=self.logger,
            enable_detail_log=self.enable_summary_logging,
        )
        if compressed:
            text = compressed.strip()
        if len(text) > cap:
            text = text[:cap] + "…"
        return text

    async def _merge_final(self, sid: str, base: str, delta: Optional[str]) -> str:
        """base（旧累计）+ delta（新增量）→ 新累计摘要；LLM 合并失败退化为拼接。"""
        base = (base or "").strip()
        delta = (delta or "").strip()
        if not base:
            return await self._cap_summary(sid, delta)
        if not delta:
            return base
        if self.enable_summary_logging and self.logger:
            self.logger.info(
                "[摘要调试] 尝试合并摘要 sid=%s old=%d 字符 new=%d 字符 timeout=%.1fs",
                sid, len(base), len(delta), self.merge_timeout_sec,
            )
        merged = await merge_summaries(
            self.ctx,
            sid,
            base,
            delta,
            model_id=self.summarize_model,
            prompt_template=self.merge_prompt_template,
            timeout_sec=self.merge_timeout_sec,
            logger=self.logger,
            enable_detail_log=self.enable_summary_logging,
        )
        if not merged:
            merged = f"{base}\n{delta}"
            if self.enable_summary_logging and self.logger:
                self.logger.info("[摘要调试] LLM 合并失败，退化为拼接")
        return await self._cap_summary(sid, merged)

    @staticmethod
    def _effective_dropped(head_text: str, dropped: List[dict], base: str) -> List[dict]:
        """非复用场景把旧摘要并入摘要输入（对齐旧版「旧摘要随 dropped 再压缩」语义）。"""
        if not dropped or not head_text or (base or "").strip():
            return dropped
        return [
            {"role": "user", "content": f"[更早的旧摘要，供参考] {head_text}"}
        ] + list(dropped)

    def _update_store_after_reset(self, sids: List[str], finals: dict):
        """重开写回后同步累计摘要存储。"""
        if not (self.cumulative_summary and self.summary_store is not None):
            return
        try:
            # 只写入本次真正生成的摘要；某成员没生成出新摘要（async 模式 /
            # 未就绪 / 生成失败）时保留旧累计 store，交由后续 base 对账与续写，
            # 避免在硬重开（头部已剥掉）时把旧累计摘要提前 pop 丢光。
            for s in sids:
                final = (finals.get(s) or "").strip()
                if final:
                    self.summary_store.set(s, final)
            self.summary_store.save()
        except Exception:
            pass

    async def _summarize_members(
        self,
        dropped_map: dict,
        group_id: str,
        head_map: Optional[dict] = None,
        preprocess: Optional[bool] = None,
    ) -> dict:
        """
        并发为各 sid 生成累计摘要：base（store/头部对账）+ delta（dropped）→ merge。
        preprocess=None 用 self.preprocess_tools；sync 关键路径调用方传
        self.preprocess_in_sync（默认 False，避免预处理阻塞回复）。
        返回 {sid: final_text}（纯文本，未包装 chunk）。
        """
        head_map = head_map or {}
        use_preprocess = self.preprocess_tools if preprocess is None else preprocess

        async def _one(sid: str) -> str:
            head_text = head_map.get(sid, "")
            base = self._resolve_base(sid, group_id, head_text)
            eff = self._effective_dropped(head_text, dropped_map[sid], base)
            delta = await summarize_history(
                self.ctx,
                sid,
                eff,
                model_id=self.summarize_model,
                prompt_template=self.summarize_prompt_template,
                timeout_sec=self.summarize_timeout_sec,
                max_input_chars=self.summarize_max_input_chars,
                max_output_chars=self.summarize_max_output_chars,
                logger=self.logger,
                enable_detail_log=self.enable_summary_logging,
                preprocess_tools=use_preprocess,
                tool_max_chars=self.tool_max_chars,
            )
            return await self._merge_final(sid, base, delta)

        sids = list(dropped_map.keys())
        finals: dict = {}
        if not sids:
            return finals
        tasks = {sid: asyncio.create_task(_one(sid)) for sid in sids}
        done, pending = await asyncio.wait(
            list(tasks.values()),
            timeout=max(1.0, self.summarize_timeout_sec + 2.0),
        )
        for sid, t in tasks.items():
            if t in done and not t.cancelled():
                try:
                    r = t.result()
                except Exception:
                    r = None
                if isinstance(r, str) and r:
                    finals[sid] = r
        for t in pending:
            t.cancel()
        if pending and self.logger:
            self.logger.warning(
                "[MERGER summary] gather timeout, %d/%d members unfinished",
                len(pending),
                len(sids),
            )
        return finals

    def _schedule_async_summaries(
        self,
        dropped_map: dict,
        group_id: str,
        head_map: Optional[dict] = None,
        expected_heads: Optional[dict] = None,
    ):
        """
        async 模式：hard 重开已完成（各 sid 带旧累计 base 先行），
        后台生成增量摘要并合并补写各 sid 记忆首部。
        """
        head_map = head_map or {}
        # 重开写回后记忆里应存在的头部：hard+async 已剥头 → ""；delta 补写 → 已写入的
        # final。不传则沿用旧语义（None 表示用 base 作期望头）。
        expected_heads = expected_heads or {}

        for sid, dropped in dropped_map.items():
            old = self._summary_tasks.get(sid)
            if old and not old.done():
                old.cancel()
            # 避免与旧后台合并任务竞争写记忆：以 async 全量摘要为准
            old_bg = self._background_merge_tasks.get(sid)
            if old_bg and not old_bg.done():
                old_bg.cancel()
            self._preheat_pending.pop(sid, None)

            async def _run(sid=sid, dropped=dropped):
                try:
                    head_text = head_map.get(sid, "")
                    base = self._resolve_base(sid, group_id, head_text)
                    eff = self._effective_dropped(head_text, dropped, base)
                    delta = await summarize_history(
                        self.ctx,
                        sid,
                        eff,
                        model_id=self.summarize_model,
                        prompt_template=self.summarize_prompt_template,
                        timeout_sec=self.summarize_timeout_sec,
                        max_input_chars=self.summarize_max_input_chars,
                        max_output_chars=self.summarize_max_output_chars,
                        logger=self.logger,
                        enable_detail_log=self.enable_summary_logging,
                        preprocess_tools=self.preprocess_tools,
                        tool_max_chars=self.tool_max_chars,
                    )
                    if not delta or not self.session_mgr:
                        return
                    final = await self._merge_final(sid, base, delta)
                    if not final:
                        return
                    # 写回：锁内只做「读头校验 + 覆写」，绝不在锁内 await LLM
                    # （threading.Lock 在事件循环里等待 LLM 会阻塞整个 loop）
                    expected = expected_heads.get(sid, base)
                    for _attempt in range(2):
                        async with self._async_reset_lock(group_id):
                            applied, cur_head = await self._write_summary_head_safe(
                                sid, expected, final
                            )
                            if applied:
                                self._update_store_after_reset([sid], {sid: final})
                                if self.logger:
                                    self.logger.info(
                                        "[MERGER summary] async summary written for %s",
                                        sid,
                                    )
                                return
                        # 锁外：期间又发生过重开 → 以当前头部为准重新对齐并再合并一次
                        # preserve_store：硬重开刚写完，镜像可能被 invalidate，
                        # 不能因读不到内容就把累计 store 清掉（那会丢旧累计摘要）。
                        new_base = self._resolve_base(
                            sid, group_id, cur_head, preserve_store=True
                        )
                        if (new_base or "") == (base or ""):
                            return  # 头部反复变化，放弃本轮补写（下轮对账修复）
                        base = new_base
                        expected = cur_head or ""
                        final = await self._merge_final(sid, base, delta)
                        if not final:
                            return
                except asyncio.CancelledError:
                    pass
                except Exception:
                    if self.logger:
                        self.logger.exception(
                            "[MERGER summary] async write failed sid=%s", sid
                        )
                finally:
                    if self._summary_tasks.get(sid) is asyncio.current_task():
                        self._summary_tasks.pop(sid, None)

            self._summary_tasks[sid] = asyncio.create_task(_run())

    def cancel_summary_tasks(self):
        for t in list(self._summary_tasks.values()):
            if t and not t.done():
                t.cancel()
        self._summary_tasks.clear()
        for t in list(self._preheat_tasks.values()):
            if t and not t.done():
                t.cancel()
        self._preheat_tasks.clear()
        self._preheat_pending.clear()
        for t in list(self._background_merge_tasks.values()):
            if t and not t.done():
                t.cancel()
        self._background_merge_tasks.clear()
        self._pending_replace.clear()

    def forget_session(self, sid: str) -> None:
        """会话被清空/删除：丢弃该 sid 的累计摘要与全部暂存/后台任务。"""
        if not sid:
            return
        if self.summary_store is not None:
            try:
                self.summary_store.pop(sid)
                self.summary_store.save()
            except Exception:
                pass
        self._preheat_pending.pop(sid, None)
        self._pending_replace.pop(sid, None)
        self._reset_gen[sid] = self._reset_gen.get(sid, 0) + 1
        for tasks in (self._summary_tasks, self._preheat_tasks, self._background_merge_tasks):
            t = tasks.pop(sid, None)
            if t is not None and not t.done():
                t.cancel()
        # 谱系只增不删会随短命会话缓慢增长：超过上限时清理无在飞任务/无 pending
        # 且未持重置锁的旧条目（保留当前 sid 与所有仍可能被任务校验的 sid）。
        if len(self._reset_gen) > 1024:
            alive = lambda d: {k for k, t in d.items() if t is not None and not t.done()}
            active = (
                alive(self._summary_tasks)
                | alive(self._preheat_tasks)
                | alive(self._background_merge_tasks)
                | set(self._preheat_pending)
                | {sid}
            )
            for _k in list(self._reset_gen):
                if len(self._reset_gen) <= 1024:
                    break
                if _k in active:
                    continue
                try:
                    lk = self._reset_locks.get(self._group_id(_k))
                except Exception:
                    lk = None
                if lk is not None and lk.locked():
                    continue
                self._reset_gen.pop(_k, None)

    async def manual_reset_with_summary(self, current_sid: str) -> dict:
        """
        压缩重开命令触发：立即对当前会话所在合并组执行「累计摘要 + 硬重开」。
        与 merge_reset_mode 无关（soft 模式下也可手动硬重开）；
        摘要仍受 summarize_mode 控制（off = 只重开不摘要）。
        返回 {"members", "keep", "ok", "fail", "summarized"}。
        """
        # 双世代：本方法是异步入口（命令直调），按镜像契约先刷新再读
        # （否则 3.0 上镜像没有该会话 ⇒ dropped 为空 ⇒ 重开把记忆写成空）。
        try:
            await refresh_mirror(self.session_mgr, force=True)
        except Exception:
            pass
        members = self._member_sids(current_sid)
        group_id = self._group_id(current_sid)
        keep = self._clamp_keep(self.merge_keep_turns)

        dropped_map = {}
        head_map = {}
        for s in members:
            parts = read_reset_parts(self.session_mgr, s, keep)
            if parts["dropped"]:
                dropped_map[s] = parts["dropped"]
            if parts["head_text"]:
                head_map[s] = parts["head_text"]

        finals: dict = {}
        missing: dict = {}
        deltas: dict = {}
        if self.summarize_mode != "off" and dropped_map:
            try:
                # 手动命令也尝试收割后台持续压缩，未就绪再现场生成
                finals, missing, deltas = await self._harvest_for_group_sync(
                    dropped_map, group_id, head_map, timeout=self.sync_wait_timeout
                )
            except Exception:
                if self.logger:
                    self.logger.exception("[MERGER summary] manual summarize failed")

        summary_chunks = {
            s: build_summary_chunk(t) for s, t in finals.items() if t
        }

        # per-group 锁：与自动 hard 重开互斥（自动发生在 to_thread 的 _build_apply_result 里）
        # 事件循环侧经 _async_reset_lock 获取；N×全量落盘整体挪到线程
        defer_q: list = []
        async with self._async_reset_lock(group_id):
            results = await asyncio.to_thread(
                hard_reset_members,
                self.session_mgr,
                members,
                keep,
                logger=self.logger,
                summary_chunks=summary_chunks or None,
                write_through=self.write_through,
                defer=defer_q,  # 3.0 异步写必须入队；2.x 忽略（直写）
            )
        # 3.0：线程区不能 await，写操作进了 defer 队列 —— 这里冲刷落盘。
        # （修复前这里没传队列 ⇒ GA 上手动重开/摘要写入被整笔跳过。）
        await flush_deferred(self.session_mgr, defer_q, logger=self.logger)
        ok = sum(1 for v in results.values() if isinstance(v, int) and v >= 0)
        fail = len(results) - ok

        # 累计摘要落盘（未生成摘要的成员保留旧累计 store，交由 base 对账/async 补写）
        self._update_store_after_reset(members, finals)
        # 谱系 +1：手动硬重开后旧预热结果全部失效
        for _s in members:
            self._reset_gen[_s] = self._reset_gen.get(_s, 0) + 1
        for _s in members:
            self._preheat_pending.pop(_s, None)

        # 未覆盖部分走 async 补写（避免手动命令也阻塞 LLM）：
        # - missing（append 策略未就绪）→ 全量 dropped 补写
        # - deltas（收割命中但锚点后仍有新增）→ 只补新增部分（base=收割摘要）
        async_map: dict = {}
        async_heads = dict(head_map)
        if missing and self.continuous_merge_strategy in ("append_then_merge", "append_only"):
            if self.logger:
                self.logger.info(
                    "[MERGER summary] manual reset: append 策略未就绪，调度 async 补写 %s",
                    list(missing.keys()),
                )
            async_map.update(missing)
        for _sid, _delta in deltas.items():
            if _delta:
                async_map[_sid] = _delta
                async_heads[_sid] = finals.get(_sid, "")
        if async_map:
            # missing（未生成摘要，hard 重开剥头）→ 期望 ""；deltas（已写 finals）
            # → 期望已写入的 final。
            manual_expected = {_s: finals.get(_s, "") for _s in async_map}
            self._schedule_async_summaries(
                async_map, group_id, async_heads, expected_heads=manual_expected
            )

        # 手动重开后：清除组级动态 keep，记录重开时间（节流自动重开）
        try:
            self._soft_state._dynamic_keep.pop(group_id, None)
            self._soft_state._last_reset[group_id] = time.time()
            self._soft_state._last_check[group_id] = time.time()
        except Exception:
            pass

        if self.logger:
            self.logger.warning(
                "[MERGER] manual reset+summary by cmd | group=%s keep=%d ok=%d fail=%d summarized=%d",
                group_id, keep, ok, fail, len(summary_chunks),
            )
        return {
            "members": members,
            "keep": keep,
            "ok": ok,
            "fail": fail,
            "summarized": len(summary_chunks),
        }

    async def apply_to_request(self, event, req: LLMRequest) -> bool:
        # 双世代：预检/收割都要读镜像 ⇒ 入口**先刷新再读**（顺序修复：之前在预检之后）。
        # 用 TTL 门控而非 force：写入侧已有 session_memory_updated 事件驱动失效
        # （main.py 订阅），TTL 兜底 ⇒ 新鲜度与读放大两全；2.x 直通 no-op。
        try:
            await refresh_mirror(self.session_mgr)
        except Exception:
            pass
        # 硬重开前摘要预检（只读，不改状态；失败不影响主流程）
        summary_chunks: Optional[dict] = None
        sync_finals: dict = {}
        sync_missing: dict = {}
        sync_deltas: dict = {}
        pending_async: Optional[tuple] = None  # (group_id, dropped_map, head_map)
        current_sid = getattr(event, "sid", None) or ""
        group_id = ""
        try:
            if current_sid and self.should_merge(current_sid):
                pre = self.precheck_hard_reset(current_sid)
                if pre:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info(
                            "[摘要调试] 预检判定需要重开，dropped_map: %s", list(pre["dropped_map"].keys())
                        )
                    group_id = self._group_id(current_sid)
                    head_map = pre.get("head_map") or {}
                    if self.summarize_mode == "sync":
                        if self.enable_summary_logging and self.logger:
                            self.logger.info("[摘要调试] 进入 sync 模式，尝试收割持续压缩 / append 策略 fallback 走 async")
                        # sync 关键路径默认不做预处理（preprocess_in_sync，避免阻塞）
                        sync_finals, sync_missing, sync_deltas = await self._harvest_for_group_sync(
                            pre["dropped_map"], group_id, head_map,
                            timeout=self.sync_wait_timeout,
                        )
                        summary_chunks = {
                            s: build_summary_chunk(t)
                            for s, t in sync_finals.items()
                            if t
                        }
                        if self.enable_summary_logging and self.logger:
                            self.logger.info("[摘要调试] sync 摘要完成，成功生成: %s", list(summary_chunks.keys()) if summary_chunks else [])
                    elif self.summarize_mode == "async":
                        if self.enable_summary_logging and self.logger:
                            self.logger.info("[摘要调试] 进入 async 模式，先捕获 dropped 数据，重开后补写")
                        # dropped 必须在重开删数据前捕获；摘要在重开后补写
                        pending_async = (group_id, pre["dropped_map"], head_map)
                else:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info("[摘要调试] 预检判定无需重开")
        except Exception:
            if self.logger:
                self.logger.exception("[MERGER summary] precheck failed (swallowed)")

        out_info: dict = {}
        defer_q: list = []
        req_snapshot = list(req.messages or [])
        # 重开前的谱系快照：build_merged_history 会在线程内把 hard_reset_sids 的谱系 +1，
        # async 模式重开后才收割预热结果，需要用重开前的谱系校验 pending。
        try:
            pre_reset_gen = {
                s: self._reset_gen.get(s, 0)
                for s in (self._member_sids(current_sid) if current_sid else [])
            }
        except Exception:
            pre_reset_gen = {}
        _task = asyncio.ensure_future(asyncio.to_thread(
            self._build_apply_result,
            event,
            req_snapshot,
            summary_chunks,
            out_info,
            sync_finals,
            defer_q,
        ))
        try:
            result = await asyncio.wait_for(asyncio.shield(_task), timeout=self._merge_timeout())
            await flush_deferred(self.session_mgr, defer_q, logger=self.logger)
        except asyncio.TimeoutError:
            if self.logger:
                self.logger.warning(
                    "[MERGER] merge timeout (%.1fs mode=%s), skip merge",
                    self._merge_timeout(),
                    self.merge_reset_mode,
                )
            # to_thread 不可取消：线程仍在跑，但它只产出数据不改 req；
            # 迟到的延迟写由完成回调兜底冲刷（flush 时重读最新记忆再应用变换）。
            def _flush_late(_t, _q=defer_q):
                if _q:
                    try:
                        asyncio.get_running_loop().create_task(
                            flush_deferred(self.session_mgr, _q, logger=self.logger))
                    except Exception:
                        pass
            _task.add_done_callback(_flush_late)
            return False
        except Exception:
            if self.logger:
                self.logger.exception("[MERGER] apply failed, skip merge")
            return False

        if result is None:
            return False
        ok = self._apply_result_to_request(req, event, result)
        if not ok:
            return False

        reset_sids = set(out_info.get("hard_reset_sids") or [])

        # sync 摘要：仅对实际发生 hard 重开的 sid 落盘累计摘要
        if sync_finals and reset_sids:
            self._update_store_after_reset(list(reset_sids), sync_finals)

        # async 摘要：仅对实际发生 hard 重开的 sid 补写；优先收割已完成的后台压缩
        if pending_async:
            async_group_id, dropped_map, head_map = pending_async
            if self.enable_summary_logging and self.logger:
                self.logger.info("[摘要调试] async 模式实际重开的 sid: %s", list(reset_sids))
            if reset_sids:
                to_schedule: dict = {}
                delta_schedule: dict = {}
                delta_heads: dict = {}
                for sid in reset_sids:
                    if sid not in dropped_map:
                        continue
                    pending = await self._harvest_continuous_compression(sid, timeout=0)
                    final = None
                    delta = None
                    if isinstance(pending, dict):
                        final, delta = self._preheat_status(
                            sid,
                            dropped_map[sid],
                            head_map.get(sid, ""),
                            async_group_id,
                            expected_gen=pre_reset_gen.get(
                                sid, self._reset_gen.get(sid, 0)
                            ),
                        )
                    if final:
                        await self._write_summary_to_memory(sid, final, async_group_id)
                        self._preheat_pending.pop(sid, None)
                        if delta:
                            delta_schedule[sid] = delta
                            delta_heads[sid] = final
                        if self.enable_summary_logging and self.logger:
                            self.logger.info(
                                "[摘要调试] async 收割并写入 %s 持续压缩摘要 (delta=%d)",
                                sid,
                                len(delta or []),
                            )
                    else:
                        to_schedule[sid] = dropped_map[sid]
                if to_schedule:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info("[摘要调试] 调度后台摘要任务: %s", list(to_schedule.keys()))
                    # async 模式 hard 重开不写摘要头（head 已被剥掉）→ 期望头为 ""
                    self._schedule_async_summaries(
                        to_schedule, async_group_id, head_map,
                        expected_heads={_s: "" for _s in to_schedule},
                    )
                if delta_schedule:
                    if self.enable_summary_logging and self.logger:
                        self.logger.info("[摘要调试] 收割后补写 delta: %s", list(delta_schedule.keys()))
                    self._schedule_async_summaries(
                        delta_schedule, async_group_id, delta_heads,
                        expected_heads=dict(delta_heads),
                    )

        # sync 模式下未生成出摘要的成员（append 策略未就绪 / immediate 生成超时）：
        # 一律走 async 补写，避免「无摘要硬重开」把 dropped 历史静默丢掉。
        if sync_missing:
            if self.enable_summary_logging and self.logger:
                self.logger.info(
                    "[摘要调试] sync 模式未就绪成员，调度 async 补写: %s",
                    list(sync_missing.keys()),
                )
            async_sids = set(sync_missing.keys()) & reset_sids
            if async_sids:
                async_map = {s: sync_missing[s] for s in async_sids}
                self._schedule_async_summaries(
                    async_map, group_id, head_map,
                    expected_heads={_s: "" for _s in async_map},
                )
        # 收割命中但锚点后仍有新增的成员：只补差量（base=已写入的收割摘要）
        if sync_deltas:
            delta_sids = set(sync_deltas.keys()) & reset_sids
            delta_map = {s: sync_deltas[s] for s in delta_sids if sync_deltas[s]}
            if delta_map:
                delta_heads = dict(head_map)
                for _s in delta_map:
                    delta_heads[_s] = sync_finals.get(_s, "")
                if self.enable_summary_logging and self.logger:
                    self.logger.info("[摘要调试] sync 收割后补写 delta: %s", list(delta_map.keys()))
                self._schedule_async_summaries(
                    delta_map, group_id, delta_heads,
                    expected_heads=dict(delta_heads),
                )
        return ok
