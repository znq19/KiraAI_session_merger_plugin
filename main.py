from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Dict, List, Optional

from core.plugin import BasePlugin, logger, on, Priority, register

def _on_batch_received(priority=Priority.LOW):
    """3.5.5+ 的 @on.im_batch_received；旧框架没有该钩子时退化为无注册。"""
    deco = getattr(on, "im_batch_received", None)
    if deco is None:
        return lambda func: func
    return deco(priority=priority)



from core.provider import LLMRequest
from core.chat.message_utils import KiraMessageBatchEvent, KiraMessageEvent, KiraIMSentResult


# ── 双世代兼容（KiraAI 3.0 GA 弃用面，DEP-2/3）─────────────────────
# 事件类首字段：2.x = message_types；3.0 = supported_elements（旧名仍收但已弃用）。
def elements_kw(cls, value):
    """按当前框架事件类的字段名构造关键字参数（dataclasses 探测，不绑版本号）。"""
    try:
        from dataclasses import fields as _dc_fields
        names = {f.name for f in _dc_fields(cls)}
    except Exception:
        names = set()
    key = "supported_elements" if "supported_elements" in names else "message_types"
    return {key: value}


def adapter_supported_elements(adapter, fallback=None):
    """双世代取适配器支持的元素类型：3.0 走 IMCapability 元数据；2.x 读 message_types。"""
    get_cap = getattr(adapter, "get_capability", None)
    if callable(get_cap):
        try:
            from core.adapter.capabilities import IMCapability
            meta = get_cap(IMCapability).get_message_metadata()
            els = getattr(meta, "supported_elements", None)
            if els is not None:
                return list(els)
        except Exception:
            pass
    els = getattr(adapter, "message_types", None)
    if els is not None:
        return list(els)
    return list(fallback or [])
from core.chat import MessageChain
from core.chat.message_elements import Text


from .anchor import DEFAULT_WINDOW_ANCHOR_PROMPT
from .compat import (
    handle_ccs_conflict,
    log_compat_status,
    maybe_disable_ads,
    maybe_disable_history_plugin,
)
from .cross_session import (
    build_route_dedup_message,
    event_has_handoff,
    is_merge_route_request_text,
    is_route_handoff_result,
    list_enabled_adapters,
    mark_event_handoff,
    route_cross_session_request,
    route_hop_of_text,
)
from .group_agent_queue import GroupAgentQueue, resolve_settle_sec
from .group_resolver import GroupResolver
from .history_tool import HistoryToolService
from .merge_engine import MergeEngine
from .observe_pool import ObservePool
from .summarizer import SUMMARY_MARKER
from .timeline import TimelineBuilder




class SessionMergerPlugin(BasePlugin):
    """会话合并 v2：读时合并官方记忆 + 未唤醒观察池偷看。"""

    def __init__(self, ctx, cfg: dict):
        super().__init__(ctx, cfg)
        self.data_dir: Optional[Path] = None
        self.resolver: Optional[GroupResolver] = None
        self.timeline: Optional[TimelineBuilder] = None
        self.engine: Optional[MergeEngine] = None
        self.history_svc: Optional[HistoryToolService] = None
        self.observe_pool: Optional[ObservePool] = None

        # mode
        self.enabled = False
        self.allowed_adapters: List[str] = []
        self.merge_all_groups = True
        self.merge_all_dms = True
        self.merge_groups_with_dms = True
        self.max_merge_sessions = 8
        self.extra_sessions: List[str] = []
        self.exclude_sessions: List[str] = []

        # context / reset
        self.max_merged_chunks = 10
        self.merge_token_limit = 15000
        self.merge_keep_turns = 6
        self.merge_reset_mode = "soft"
        self.merge_check_interval_sec = 60
        self.chars_per_token = 2.0
        self.other_session_timeout = 20
        self.other_session_timeout_private = 0
        self.other_session_timeout_group = 0
        self.unmentioned_probability = 0.01
        self.max_observe_per_session = 20
        self.peek_max_messages = 3
        self.include_tool_traces = True
        self.drop_unpaired_tools = True
        self.source_tag_mode = "prefix"
        self.cross_session_time_order = True
        self.merge_build_timeout_sec = 5.0
        # v2：写穿式硬重开 + 合并排序模式 + 累积摘要 + CCS 互斥
        self.hard_write_through = True
        self.merge_order_mode = "session_blocks"
        self.cumulative_summary = True
        self.merge_prompt_template = ""
        self.self_compress_prompt_template = ""
        self.ccs_conflict_policy = "disable_ccs"
        self.summary_store = None
        # 双触发 + 摘要输入预处理
        self.merge_trigger_mode = "tokens"
        self.merge_trigger_rounds = 0
        self.preprocess_tool_results = True
        self.tool_result_max_chars = 2000
        self.preprocess_in_sync = False
        self.merge_timeout_sec = 120.0
        self.preheat_ratio = 0.7
        self.sync_wait_timeout = 0.0
        # 持续压缩合并策略（v3：支持 immediate / append_then_merge / append_only）
        self.continuous_merge_strategy = "append_then_merge"
        self.background_merge_max_concurrent = 5
        self.background_merge_timeout_sec = 120.0
        self.replace_concat_after_merge = True
        self.background_merge_retry_interval_sec = 30.0
        self.background_merge_max_retries = 3
        self.max_concat_summary_chars = 5000
        self.concat_overflow_strategy = "self_compress"
        # 缓存修复：time 段挪到请求队尾
        self.move_time_to_tail = True


        # anchor
        self.enable_window_anchor = True
        self.window_anchor_prompt = DEFAULT_WINDOW_ANCHOR_PROMPT

        # 硬重开前摘要
        self.summarize_mode = "off"
        self.summarize_model = ""
        self.summarize_timeout_sec = 60.0
        self.summarize_max_input_chars = 10000
        self.summarize_max_output_chars = 5000
        self.summarize_prompt_template = ""

        # history tool
        self.enable_history_tool = True
        self.disable_history_plugin = True
        self.http_host = "localhost"
        self.http_port = 3000
        self.access_token = ""
        self.master_id = ""
        self.allowed_users: List[str] = []
        self.restricted_groups: List[str] = []
        self.cache_ttl_sec = 120

        # commands
        self.enable_status_command = False
        self.status_commands: List[str] = ["/merge s", "/合并状态"]
        self.enable_preview_command = False
        self.preview_commands: List[str] = ["/merge p", "/合并预览"]
        self.command_allowed_users: List[str] = []

        # reboot all (参考 reboot_plugin)
        self.enable_reboot_all_command = True
        self.reboot_all_commands: List[str] = ["/reboota"]
        self.reboot_all_enable_permission = False
        self.reboot_all_allowed_users: List[str] = []
        self.reboot_all_success_message = (
            "✅ 已清除全部合并会话的上下文记忆（共 {count} 个），我们可以重新开始对话了！"
        )
        self.reboot_all_permission_denied_message = (
            "❌ 权限不足：您没有全部重启合并会话的权限"
        )
        self.reboot_all_error_message = "❌ 全部重启失败: {error}"

        # 压缩重开命令（对齐 reboot_all：list 关键词 + 白名单 + 整句匹配）
        self.enable_reset_summary_command = False
        self.reset_summary_commands: List[str] = ["/resum"]
        self.reset_summary_enable_permission = False
        self.reset_summary_allowed_users: List[str] = []
        self.reset_summary_success_message = (
            "✅ 已压缩重开当前合并组的会话记忆（共 {count} 个，保留最近 {keep} 轮{summary}），"
            "我们可以重新开始了！"
        )
        self.reset_summary_permission_denied_message = (
            "❌ 权限不足：您没有压缩重开合并会话的权限"
        )
        self.reset_summary_error_message = "❌ 压缩重开失败: {error}"

        # 合并组单一 agent 队列（逻辑一个窗口）
        self.enable_group_agent_queue = True
        self.group_agent_lock_ttl_sec = 180
        self.group_agent_settle_sec = 0.4
        self.group_agent_max_queue = 32
        self.group_queue: Optional[GroupAgentQueue] = None
        self._memory_write_wrapped = False
        self._orig_update_memory = None
        self._event_bus = None
        self._drain_tasks: Dict[str, asyncio.Task] = {}
        # 组锁 TTL 兜底释放任务（周期扫过期锁，避免批次未走到 update_memory 时队列永久滞留）
        self._group_sweeper_task: Optional[asyncio.Task] = None

        # debug
        self.enable_debug_log = False
        self.log_merged_message_preview = False
        self.enable_send_debug_log = False

        # compat
        self.auto_disable_ads = False

        # 跨会话 session_send 去重：无向 frozenset({source, target}) -> last_ts
        self._session_send_dedup: Dict[frozenset, float] = {}
        self.session_send_dedup_sec = 25
        self._session_send_wrapped = False
        # 包装版本：升级后强制重装，避免热重载残留「直达」旧包装
        # 9 = 同会话拒绝文案 + description/tip 收紧（当前会话直接 xml）
        # 10 = 路由 hop 计数（≥2 拒投递，防乒乓）+ 无向去重键
        self._SESSION_SEND_WRAP_VERSION = 10





    def _load_cfg(self):

        cfg = self.plugin_cfg or {}

        mode = cfg.get("section_mode", {})
        self.enabled = bool(mode.get("enabled", False))
        adapters = mode.get("allowed_adapters", [])
        if isinstance(adapters, str):
            adapters = [adapters]
        self.allowed_adapters = [str(a).strip() for a in adapters if str(a).strip()]
        self.merge_all_groups = bool(mode.get("merge_all_groups", True))
        self.merge_all_dms = bool(mode.get("merge_all_dms", True))
        self.merge_groups_with_dms = bool(mode.get("merge_groups_with_dms", True))
        # 跨适配器合并（如把 webchat 面板会话与 QQ 会话并入同一条时间线）
        self.merge_across_adapters = bool(mode.get("merge_across_adapters", False))
        self.max_merge_sessions = int(mode.get("max_merge_sessions", 8) or 8)

        extra = mode.get("extra_sessions", None)
        if extra is None:
            extra = mode.get("pool_map", [])
        if isinstance(extra, str):
            extra = [extra]
        self.extra_sessions = [str(s).strip() for s in (extra or []) if str(s).strip()]

        exclude = mode.get("exclude_sessions", [])
        if isinstance(exclude, str):
            exclude = [exclude]
        self.exclude_sessions = [str(s).strip() for s in (exclude or []) if str(s).strip()]

        ctx_sec = cfg.get("section_context", {})
        act_sec = cfg.get("section_session_activity", {})
        disp_sec = cfg.get("section_merge_display", {})
        trig_sec = cfg.get("section_reset_trigger", {})
        # 兼容旧版：这些字段原先都在 section_context，现在拆分到新分组。
        # 新分组优先：reset_trigger > merge_display > session_activity > context，
        # 这样旧 section_context 里的残留值不会覆盖用户在新分组里设置的值。
        merged_ctx: dict = {}
        for sec in (trig_sec, disp_sec, act_sec, ctx_sec):
            if isinstance(sec, dict):
                for k, v in sec.items():
                    merged_ctx.setdefault(k, v)

        self.max_merged_chunks = int(
            merged_ctx.get(
                "max_merged_chunks",
                merged_ctx.get("max_pool_turns", 10),
            )
            or 10
        )
        # 兼容旧 key max_merged_tokens
        self.merge_token_limit = int(
            merged_ctx.get(
                "merge_token_limit",
                merged_ctx.get("max_merged_tokens", merged_ctx.get("max_pool_tokens", 30000)),
            )
            or 30000
        )
        self.merge_keep_turns = int(merged_ctx.get("merge_keep_turns", 6) or 6)
        self.merge_reset_mode = str(merged_ctx.get("merge_reset_mode", "soft") or "soft").lower()
        if self.merge_reset_mode not in ("soft", "hard"):
            self.merge_reset_mode = "soft"
        self.merge_check_interval_sec = int(merged_ctx.get("merge_check_interval_sec", 60) or 0)
        self.chars_per_token = float(merged_ctx.get("chars_per_token", 2.0))
        self.other_session_timeout = int(merged_ctx.get("other_session_timeout", 20) or 0)
        self.other_session_timeout_private = int(
            merged_ctx.get("other_session_timeout_private", 0) or 0
        )
        self.other_session_timeout_group = int(
            merged_ctx.get("other_session_timeout_group", 0) or 0
        )
        self.unmentioned_probability = float(
            merged_ctx.get("unmentioned_probability", 0.01) or 0
        )
        self.max_observe_per_session = int(
            merged_ctx.get("max_observe_per_session", 20) or 20
        )
        self.peek_max_messages = int(merged_ctx.get("peek_max_messages", 3) or 3)
        self.include_tool_traces = bool(merged_ctx.get("include_tool_traces", True))
        self.drop_unpaired_tools = bool(merged_ctx.get("drop_unpaired_tools", True))
        self.source_tag_mode = str(merged_ctx.get("source_tag_mode", "prefix") or "prefix")
        # merge_order_mode（新）优先；老的 cross_session_time_order 仅作兼容回退
        _mom = merged_ctx.get("merge_order_mode", None)
        if _mom is None:
            _mom = "time" if bool(merged_ctx.get("cross_session_time_order", True)) else "session_blocks"
        self.merge_order_mode = str(_mom or "time").lower()
        if self.merge_order_mode not in ("time", "session_blocks"):
            self.merge_order_mode = "time"
        self.cross_session_time_order = self.merge_order_mode == "time"
        self.hard_write_through = bool(merged_ctx.get("hard_write_through", True))
        # 双触发：tokens=合并视图估算超限；rounds=成员磁盘轮数对齐框架窗口
        self.merge_trigger_mode = str(
            merged_ctx.get("merge_trigger_mode", "tokens") or "tokens"
        ).lower()
        if self.merge_trigger_mode not in ("tokens", "rounds", "either"):
            self.merge_trigger_mode = "tokens"
        _mtr = merged_ctx.get("merge_trigger_rounds", 0)
        self.merge_trigger_rounds = int(_mtr if _mtr is not None else 0)
        # 缓存修复：保证 time 段离开 system prompt、随当前消息走（框架同款方式）。
        # 新框架且 dynamic_position=latest_user 时框架自行重定位，插件让位；
        # 旧框架或框架开关关闭时插件复刻框架方式兑底。
        self.move_time_to_tail = bool(merged_ctx.get("move_time_to_tail", True))
        self.merge_build_timeout_sec = float(
            merged_ctx.get("merge_build_timeout_sec", 5.0) or 5.0
        )
        if self.merge_build_timeout_sec < 1.0:
            self.merge_build_timeout_sec = 1.0
        # 优先 section_mode；兼容旧配置写在 section_context
        mode_for_dedup = cfg.get("section_mode") or {}
        if not isinstance(mode_for_dedup, dict):
            mode_for_dedup = {}
        if "session_send_dedup_sec" in mode_for_dedup:
            self.session_send_dedup_sec = int(
                mode_for_dedup.get("session_send_dedup_sec", 25) or 0
            )
        else:
            self.session_send_dedup_sec = int(
                merged_ctx.get("session_send_dedup_sec", 25) or 0
            )

        if self.session_send_dedup_sec < 0:
            self.session_send_dedup_sec = 0



        anchor = cfg.get("section_anchor", {})

        self.enable_window_anchor = bool(anchor.get("enable_window_anchor", True))
        self.window_anchor_prompt = (
            anchor.get("window_anchor_prompt", DEFAULT_WINDOW_ANCHOR_PROMPT)
            or DEFAULT_WINDOW_ANCHOR_PROMPT
        )

        summ = cfg.get("section_summarize", {})
        if not isinstance(summ, dict):
            summ = {}
        # 兼容：这些字段新版 schema 放在 section_summary_advanced，旧版在 section_summarize
        adv = cfg.get("section_summary_advanced", {})
        if not isinstance(adv, dict):
            adv = {}

        def _adv_or_summ(key, default=None):
            if key in adv:
                return adv.get(key)
            return summ.get(key, default)

        self.summarize_mode = str(summ.get("summarize_mode", "off") or "off").lower()
        if self.summarize_mode not in ("off", "sync", "async"):
            self.summarize_mode = "off"
        self.summarize_model = str(summ.get("summarize_model", "") or "")
        self.summarize_timeout_sec = float(summ.get("summarize_timeout_sec", 60.0) or 60.0)
        # 注意：0 是合法值（表示无上限），不能用 `or 默认值` 读取
        _mic = summ.get("summarize_max_input_chars", 10000)
        self.summarize_max_input_chars = int(_mic if _mic is not None else 10000)
        _moc = summ.get("summarize_max_output_chars", 5000)
        self.summarize_max_output_chars = int(_moc if _moc is not None else 5000)
        self.summarize_prompt_template = str(
            summ.get("summarize_prompt_template", "") or ""
        )
        # 累积摘要（借鉴 CCS：旧摘要 + 新增量合并）
        self.cumulative_summary = bool(summ.get("cumulative_summary", True))
        self.merge_prompt_template = str(summ.get("merge_prompt_template", "") or "")
        self.self_compress_prompt_template = str(
            _adv_or_summ("self_compress_prompt_template", "") or ""
        )
        # 摘要输入预处理（超长 tool 结果/图片描述先压缩再摘要）
        self.preprocess_tool_results = bool(_adv_or_summ("preprocess_tool_results", True))
        _tmc = _adv_or_summ("tool_result_max_chars", 2000)
        self.tool_result_max_chars = int(_tmc if _tmc is not None else 2000)
        self.preprocess_in_sync = bool(_adv_or_summ("preprocess_in_sync", False))
        self.merge_timeout_sec = float(_adv_or_summ("merge_timeout_sec", 120.0) or 120.0)
        try:
            self.preheat_ratio = float(summ.get("preheat_ratio", 0.7))
        except (TypeError, ValueError):
            self.preheat_ratio = 0.7
        if self.preheat_ratio < 0:
            self.preheat_ratio = 0.0
        if self.preheat_ratio > 1:
            self.preheat_ratio = 1.0
        try:
            self.sync_wait_timeout = float(summ.get("sync_wait_timeout", 0.0))
        except (TypeError, ValueError):
            self.sync_wait_timeout = 0.0
        if self.sync_wait_timeout < 0:
            self.sync_wait_timeout = 0.0
        # 持续压缩合并策略
        _cms = str(_adv_or_summ("continuous_merge_strategy", "append_then_merge") or "append_then_merge").lower()
        if _cms not in ("immediate", "append_then_merge", "append_only"):
            _cms = "append_then_merge"
        self.continuous_merge_strategy = _cms
        self.background_merge_max_concurrent = max(1, int(_adv_or_summ("background_merge_max_concurrent", 5) or 5))
        self.background_merge_timeout_sec = max(1.0, float(_adv_or_summ("background_merge_timeout_sec", 120.0) or 120.0))
        self.replace_concat_after_merge = bool(_adv_or_summ("replace_concat_after_merge", True))
        self.background_merge_retry_interval_sec = max(1.0, float(_adv_or_summ("background_merge_retry_interval_sec", 30.0) or 30.0))
        self.background_merge_max_retries = max(0, int(_adv_or_summ("background_merge_max_retries", 3) or 3))
        self.max_concat_summary_chars = max(500, int(_adv_or_summ("max_concat_summary_chars", 5000) or 5000))
        _cos = str(_adv_or_summ("concat_overflow_strategy", "self_compress") or "self_compress").lower()
        if _cos not in ("self_compress", "truncate_fifo", "none"):
            _cos = "self_compress"
        self.concat_overflow_strategy = _cos
        # 摘要详细日志：主配置在 section_summarize；兼容旧版写在 section_debug 的同名开关
        _summ_log = summ.get("enable_summary_logging", None)
        if _summ_log is None:
            _summ_log = (cfg.get("section_debug", {}) or {}).get(
                "enable_summary_logging", False
            )
        self.enable_summary_logging = bool(_summ_log)

        hist = cfg.get("section_history_tool", {})
        http_legacy = cfg.get("section_http", {})
        perm_legacy = cfg.get("section_history_permission", {})
        self.enable_history_tool = bool(hist.get("enable_history_tool", True))
        self.disable_history_plugin = bool(hist.get("disable_history_plugin", True))
        self.http_host = hist.get("http_host", http_legacy.get("onebot_http_host", "localhost"))
        self.http_port = int(hist.get("http_port", http_legacy.get("onebot_http_port", 3000)))
        self.access_token = hist.get(
            "access_token", http_legacy.get("onebot_access_token", "")
        ) or ""
        self.master_id = str(hist.get("master_id", perm_legacy.get("master_id", "")) or "")
        au = hist.get("allowed_users", perm_legacy.get("allowed_users", []))
        if isinstance(au, str):
            au = [x.strip() for x in au.split(",") if x.strip()]
        self.allowed_users = [str(u).strip() for u in (au or []) if str(u).strip()]
        rg = hist.get("restricted_groups", perm_legacy.get("restricted_groups", []))
        if isinstance(rg, str):
            rg = [x.strip() for x in rg.split(",") if x.strip()]
        self.restricted_groups = [str(g).strip() for g in (rg or []) if str(g).strip()]
        self.cache_ttl_sec = int(hist.get("cache_ttl_sec", 30))
        # 熔断参数：默认 60s（用户反馈 120s 太长）
        self.circuit_fail_threshold = int(hist.get("circuit_fail_threshold", 2) or 2)
        self.circuit_open_sec = float(hist.get("circuit_open_sec", 60.0) or 60.0)
        # WS 通道优先（复用适配器连接，与转发/撤回同一 ID 命名空间，
        # SnowLuma 下 get_msg 可反查）；关闭则仅用 HTTP 通道
        self.history_use_ws = bool(hist.get("use_ws", True))

        # 定位（时间/用户/关键词）配置：全部带默认值，不配置即保持旧行为
        self.locate_cfg = {
            "enable_locate": bool(hist.get("enable_locate", True)),
            "enable_keyword": bool(hist.get("enable_keyword", True)),
            "enable_time_range": bool(hist.get("enable_time_range", True)),
            "enable_user_filter": bool(hist.get("enable_user_filter", True)),
            "default_scan_limit": int(hist.get("default_scan_limit", 300) or 300),
            "max_scan_limit": int(hist.get("max_scan_limit", 0) or 0),
            "scan_max_seconds": float(hist.get("scan_max_seconds", 25) or 25),
            "max_fetch_per_request": int(hist.get("max_fetch_per_request", 50) or 50),
            "fetch_timeout_sec": float(hist.get("fetch_timeout_sec", 15) or 15),
            "max_scanned_per_turn": int(hist.get("max_scanned_per_turn", 3000) or 3000),
            "early_stop_on_enough": bool(hist.get("early_stop_on_enough", True)),
            "detect_boundary": bool(hist.get("detect_boundary", True)),
            "keyword_case_sensitive": bool(hist.get("keyword_case_sensitive", False)),
            "max_keywords": int(hist.get("max_keywords", 5) or 5),
            "offset_max": int(hist.get("offset_max", 1000) or 1000),
            "max_return_count": int(hist.get("max_return_count", 80) or 80),
            "locate_fallback_on_error": bool(hist.get("locate_fallback_on_error", True)),
            "locate_head_meta": bool(hist.get("locate_head_meta", True)),
            "locate_cache_ttl_sec": int(hist.get("locate_cache_ttl_sec", 120) or 120),
            "max_calls_per_turn": int(hist.get("max_calls_per_turn", 3) or 3),
            "max_calls_per_target_per_turn": int(
                hist.get("max_calls_per_target_per_turn", 2) or 2),
        }

        cmd = cfg.get("section_command", {})
        self.enable_status_command = bool(cmd.get("enable_status_command", False))
        sc = cmd.get("status_commands", cmd.get("status_command", ["/merge s", "/合并状态"]))
        if isinstance(sc, str):
            sc = [sc]
        self.status_commands = [str(x).strip() for x in (sc or []) if str(x).strip()]
        self.enable_preview_command = bool(cmd.get("enable_preview_command", False))
        pc = cmd.get("preview_commands", cmd.get("preview_command", ["/merge p", "/合并预览"]))
        if isinstance(pc, str):
            pc = [pc]
        self.preview_commands = [str(x).strip() for x in (pc or []) if str(x).strip()]
        cau = cmd.get("command_allowed_users", [])
        if isinstance(cau, str):
            cau = [cau]
        self.command_allowed_users = [str(u).strip() for u in (cau or []) if str(u).strip()]

        self.enable_reboot_all_command = bool(cmd.get("enable_reboot_all_command", True))
        rac = cmd.get("reboot_all_commands", cmd.get("reboot_all_command", ["/reboota"]))
        if isinstance(rac, str):
            rac = [rac]
        self.reboot_all_commands = [str(x).strip() for x in (rac or []) if str(x).strip()]
        if not self.reboot_all_commands:
            self.reboot_all_commands = ["/reboota"]
        self.reboot_all_enable_permission = bool(
            cmd.get("reboot_all_enable_permission", False)
        )
        rau = cmd.get("reboot_all_allowed_users", [])
        if isinstance(rau, str):
            rau = [x.strip() for x in rau.split(",") if x.strip()]
        self.reboot_all_allowed_users = [
            str(u).strip() for u in (rau or []) if str(u).strip()
        ]
        self.reboot_all_success_message = str(
            cmd.get(
                "reboot_all_success_message",
                "✅ 已清除全部合并会话的上下文记忆（共 {count} 个），我们可以重新开始对话了！",
            )
            or "✅ 已清除全部合并会话的上下文记忆（共 {count} 个），我们可以重新开始对话了！"
        )
        self.reboot_all_permission_denied_message = str(
            cmd.get(
                "reboot_all_permission_denied_message",
                "❌ 权限不足：您没有全部重启合并会话的权限",
            )
            or "❌ 权限不足：您没有全部重启合并会话的权限"
        )
        self.reboot_all_error_message = str(
            cmd.get("reboot_all_error_message", "❌ 全部重启失败: {error}")
            or "❌ 全部重启失败: {error}"
        )

        # 压缩重开命令（对齐 reboot_all）
        self.enable_reset_summary_command = bool(
            cmd.get("enable_reset_summary_command", False)
        )
        rsc = cmd.get(
            "reset_summary_commands",
            cmd.get("reset_summary_command", ["/resum"]),
        )
        if isinstance(rsc, str):
            rsc = [rsc]
        self.reset_summary_commands = [
            str(x).strip() for x in (rsc or []) if str(x).strip()
        ]
        # 兼容旧版 trigger_keywords（逗号分隔字符串）：并入命令列表
        legacy_kw = str(summ.get("trigger_keywords", "") or "").strip()
        if legacy_kw:
            for kw in legacy_kw.split(","):
                kw = kw.strip()
                if kw and kw not in self.reset_summary_commands:
                    self.reset_summary_commands.append(kw)
        if not self.reset_summary_commands:
            self.reset_summary_commands = ["/resum"]
        self.reset_summary_enable_permission = bool(
            cmd.get("reset_summary_enable_permission", False)
        )
        rsau = cmd.get("reset_summary_allowed_users", [])
        if isinstance(rsau, str):
            rsau = [x.strip() for x in rsau.split(",") if x.strip()]
        self.reset_summary_allowed_users = [
            str(u).strip() for u in (rsau or []) if str(u).strip()
        ]
        self.reset_summary_success_message = str(
            cmd.get(
                "reset_summary_success_message",
                "✅ 已压缩重开当前合并组的会话记忆（共 {count} 个，保留最近 {keep} 轮{summary}），"
                "我们可以重新开始了！",
            )
            or "✅ 已压缩重开当前合并组的会话记忆（共 {count} 个，保留最近 {keep} 轮{summary}），我们可以重新开始了！"
        )
        self.reset_summary_permission_denied_message = str(
            cmd.get(
                "reset_summary_permission_denied_message",
                "❌ 权限不足：您没有压缩重开合并会话的权限",
            )
            or "❌ 权限不足：您没有压缩重开合并会话的权限"
        )
        self.reset_summary_error_message = str(
            cmd.get("reset_summary_error_message", "❌ 压缩重开失败: {error}")
            or "❌ 压缩重开失败: {error}"
        )

        # 组级 agent 队列（独立分组；兼容旧配置写在 section_context 的情况）
        q_sec = cfg.get("section_group_agent_queue") or {}
        ctx_legacy = cfg.get("section_context") or {}
        if not isinstance(q_sec, dict):
            q_sec = {}
        if not isinstance(ctx_legacy, dict):
            ctx_legacy = {}

        def _q_get(key, default):
            if key in q_sec:
                return q_sec.get(key)
            return ctx_legacy.get(key, default)

        self.enable_group_agent_queue = bool(_q_get("enable_group_agent_queue", True))
        self.group_agent_lock_ttl_sec = int(
            _q_get("group_agent_lock_ttl_sec", 180) or 180
        )
        # v2.8.1：settle 默认 0.4 → 0（组锁释放发生在 update_memory 同步落盘之后，
        # 立即调度是安全的；旧默认 0.4 只留下"显示与实际不一致"）。存量配置迁移见
        # resolve_settle_sec() 与 _migrate_settle_config()。
        # ⚠ resolve_settle_sec 必须走**相对导入**（见文件顶部 import）：框架把插件目录当
        #   包加载（plugins.<dir>.main），插件目录不在 sys.path 上，绝对导入会
        #   ModuleNotFoundError → initialize 直接失败（v2.8.1 事故，v2.8.2 修复）。
        self.group_agent_settle_sec, self._settle_needs_migration = resolve_settle_sec(
            _q_get("group_agent_settle_sec", None)
        )
        self.group_agent_max_queue = int(_q_get("group_agent_max_queue", 32) or 32)

        debug = cfg.get("section_debug", {})
        self.enable_debug_log = bool(debug.get("enable_debug_log", False))
        self.log_merged_message_preview = bool(debug.get("log_merged_message_preview", False))
        self.enable_send_debug_log = bool(debug.get("enable_send_debug_log", False))

        compat = cfg.get("section_compat", {})
        self.auto_disable_ads = bool(compat.get("auto_disable_ads", False))
        self.ccs_conflict_policy = str(
            compat.get("ccs_conflict_policy", "disable_ccs") or "disable_ccs"
        ).lower()
        if self.ccs_conflict_policy not in ("disable_ccs", "disable_self", "ignore"):
            self.ccs_conflict_policy = "disable_ccs"

    def _build_components(self):

        self.resolver = GroupResolver(
            session_mgr=self.ctx.session_mgr,
            enabled=self.enabled,
            allowed_adapters=self.allowed_adapters,
            merge_all_groups=self.merge_all_groups,
            merge_all_dms=self.merge_all_dms,
            merge_groups_with_dms=self.merge_groups_with_dms,
            merge_across_adapters=self.merge_across_adapters,
            extra_sessions=self.extra_sessions,
            exclude_sessions=self.exclude_sessions,
        )
        self.timeline = TimelineBuilder(
            session_mgr=self.ctx.session_mgr,
            chars_per_token=self.chars_per_token,
            include_tool_traces=self.include_tool_traces,
            drop_unpaired_tools=self.drop_unpaired_tools,
            cross_session_time_order=self.cross_session_time_order,
            debug=self.enable_debug_log,
            logger=logger,
        )
        self.observe_pool = ObservePool(
            data_dir=self.data_dir,
            max_per_session=self.max_observe_per_session,
            other_session_timeout=self.other_session_timeout,
            other_session_timeout_private=self.other_session_timeout_private,
            other_session_timeout_group=self.other_session_timeout_group,
            logger=logger,
        )
        # 累计摘要存储（插件数据目录持久化，按成员 sid）
        self.summary_store = None
        try:
            from .summarizer import CumulativeSummaryStore

            self.summary_store = CumulativeSummaryStore(
                self.data_dir / "cumulative_summaries.json"
            )
            self.summary_store.load()
        except Exception as e:
            logger.warning("[MERGER] 累计摘要存储初始化失败，降级为非累积模式: %s", e)
        self.engine = MergeEngine(
            session_mgr=self.ctx.session_mgr,
            resolver=self.resolver,
            timeline=self.timeline,
            observe_pool=self.observe_pool,
            max_merged_chunks=self.max_merged_chunks,
            merge_token_limit=self.merge_token_limit,
            merge_keep_turns=self.merge_keep_turns,
            merge_reset_mode=self.merge_reset_mode,
            merge_check_interval_sec=self.merge_check_interval_sec,
            chars_per_token=self.chars_per_token,
            max_merge_sessions=self.max_merge_sessions,
            other_session_timeout=self.other_session_timeout,
            other_session_timeout_private=self.other_session_timeout_private,
            other_session_timeout_group=self.other_session_timeout_group,
            unmentioned_probability=self.unmentioned_probability,
            peek_max_messages=self.peek_max_messages,
            source_tag_mode=self.source_tag_mode,
            enable_window_anchor=self.enable_window_anchor,
            window_anchor_prompt=self.window_anchor_prompt,
            merge_build_timeout_sec=self.merge_build_timeout_sec,
            ctx=self.ctx,
            summarize_mode=self.summarize_mode,
            summarize_model=self.summarize_model,
            summarize_timeout_sec=self.summarize_timeout_sec,
            summarize_max_input_chars=self.summarize_max_input_chars,
            summarize_max_output_chars=self.summarize_max_output_chars,
            summarize_prompt_template=self.summarize_prompt_template,
            enable_summary_logging=self.enable_summary_logging,
            summary_store=self.summary_store,
            cumulative_summary=self.cumulative_summary,
            merge_prompt_template=self.merge_prompt_template,
            self_compress_prompt_template=self.self_compress_prompt_template,
            write_through=self.hard_write_through,
            merge_order_mode=self.merge_order_mode,
            merge_trigger_mode=self.merge_trigger_mode,
            merge_trigger_rounds=self.merge_trigger_rounds,
            preprocess_tools=self.preprocess_tool_results,
            tool_max_chars=self.tool_result_max_chars,
            preprocess_in_sync=self.preprocess_in_sync,
            merge_timeout_sec=self.merge_timeout_sec,
            preheat_ratio=self.preheat_ratio,
            sync_wait_timeout=self.sync_wait_timeout,
            continuous_merge_strategy=self.continuous_merge_strategy,
            background_merge_max_concurrent=self.background_merge_max_concurrent,
            background_merge_timeout_sec=self.background_merge_timeout_sec,
            replace_concat_after_merge=self.replace_concat_after_merge,
            background_merge_retry_interval_sec=self.background_merge_retry_interval_sec,
            background_merge_max_retries=self.background_merge_max_retries,
            max_concat_summary_chars=self.max_concat_summary_chars,
            concat_overflow_strategy=self.concat_overflow_strategy,
            debug=self.enable_debug_log,
            log_preview=self.log_merged_message_preview,
            reset_command_enabled=self.enable_reset_summary_command,
            logger=logger,
        )

        self.history_svc = HistoryToolService(
            http_host=self.http_host,
            http_port=self.http_port,
            access_token=self.access_token,
            master_id=self.master_id,
            allowed_users=self.allowed_users,
            restricted_groups=self.restricted_groups,
            cache_ttl_sec=self.cache_ttl_sec,
            circuit_fail_threshold=self.circuit_fail_threshold,
            circuit_open_sec=self.circuit_open_sec,
            use_ws=self.history_use_ws,
            ctx=self.ctx,
            logger=logger,
            locate_cfg=self.locate_cfg,
        )

        # 合并组单一 Agent 队列（组内串行）：之前只声明了字段但从未实例化，
        # 导致 enable_group_agent_queue 形同虚设。这里真正接上。
        self.group_queue = GroupAgentQueue(
            enabled=self.enable_group_agent_queue,
            lock_ttl_sec=self.group_agent_lock_ttl_sec,
            settle_sec=self.group_agent_settle_sec,
            max_queue_per_group=self.group_agent_max_queue,
            logger=logger,
        )

    async def initialize(self):
        self.data_dir = self.ctx.get_plugin_data_dir()
        self._load_cfg()
        self._build_components()
        if self.enabled and self.enable_group_agent_queue and self.group_queue is not None:
            # 落盘后释放组锁 + 调度队列（必须在 update_memory 真实完成后执行）
            self._wrap_update_memory()
            if self._group_sweeper_task is None or self._group_sweeper_task.done():
                self._group_sweeper_task = asyncio.create_task(self._group_queue_sweeper())
        if getattr(self, "_settle_needs_migration", False):
            self._migrate_settle_config()

        await log_compat_status(self.ctx.plugin_mgr, logger)

        if self.disable_history_plugin and self.enable_history_tool:
            await maybe_disable_history_plugin(self.ctx.plugin_mgr, True, logger)

        # hard 模式与 ADS 互斥；soft 仅在用户显式 auto_disable_ads 时关 ADS
        if self.merge_reset_mode == "hard" or self.auto_disable_ads:
            await maybe_disable_ads(self.ctx.plugin_mgr, True, logger)
            if self.merge_reset_mode == "hard":
                logger.warning(
                    "合并超限模式为 hard：已自动禁用 ADS，避免与组级硬重开冲突"
                )

        # 与 CCS（ContextCondensation）互斥：soft/hard 都需要
        # （CCS 钩子在 KSM 之后，会把合并视图镜像后写回磁盘 → 跨会话污染）
        try:
            ccs_result = await handle_ccs_conflict(
                self.ctx.plugin_mgr, self.ccs_conflict_policy, logger
            )
            if ccs_result == "self_disabled":
                self.enabled = False
                logger.warning("[session_merger] 按策略 disable_self：合并功能已停用")
        except Exception as e:
            logger.warning("[session_merger] CCS 冲突处理失败: %s", e)

        # 会话生命周期事件：用户清空/删除会话时同步丢弃累计摘要与暂存，
        # 防止旧摘要污染同一 sid 上的新会话（旧框架无此事件时自动跳过）
        try:
            bus = getattr(self.ctx, "event_bus", None)
            if bus is not None:
                bus.subscribe("session_memory_written", self._on_session_memory_written)
                # 追加事件（新消息入记忆）：3.0 的镜像靠事件保持新鲜 —— 不订阅会在
                # TTL 窗口内读到旧镜像，漏掉刚写入的消息（摘要差量/重开判定被带偏）。
                bus.subscribe("session_memory_updated", self._on_session_memory_updated)
                bus.subscribe("session_deleted", self._on_session_deleted)
                self._event_bus = bus
        except Exception as e:
            logger.warning("[MERGER] 会话事件订阅失败（不影响主流程）: %s", e)

        logger.info(
            "会话合并初始化 enabled=%s mode=%s max_sessions=%d chunks=%d "
            "token_limit=%d keep=%d timeout=%dm peek=%.3f group_queue=%s summarize=%s "
            "order=%s write_through=%s cumulative=%s ccs_policy=%s trigger=%s preprocess=%s "
            "continuous=%s@%.2f sync_wait=%.1fs",
            self.enabled,
            self.merge_reset_mode,
            self.max_merge_sessions,
            self.max_merged_chunks,
            self.merge_token_limit,
            self.merge_keep_turns,
            self.other_session_timeout,
            self.unmentioned_probability,
            self.enable_group_agent_queue,
            self.summarize_mode,
            self.merge_order_mode,
            self.hard_write_through,
            self.cumulative_summary,
            self.ccs_conflict_policy,
            self.merge_trigger_mode,
            self.preprocess_tool_results,
            self.summarize_mode if self.summarize_mode != "off" else "off",
            self.preheat_ratio,
            self.sync_wait_timeout,
        )

    @on.loaded()
    async def on_loaded(self, *_):
        """全部插件加载完后接管 session_send。"""
        self._ensure_session_send_wrap()
        self._warn_group_lock_ttl()

    def _warn_group_lock_ttl(self):
        """组锁 TTL 必须 > 预期最长一轮 agent（含工具循环）。

        TTL 强放锁后重放批次可能撞上仍在跑的一轮（并行轮，打破"组内单窗口"）。
        这里只告警不改配置；建议 group_agent_lock_ttl_sec ≥ 600。
        """
        try:
            if not self.enable_group_agent_queue:
                return
            ttl = float(self.group_agent_lock_ttl_sec or 180)
            tool_to = 60.0
            try:
                tool_to = float(
                    self.ctx.config.get_config("bot_config.agent.tool_call_timeout")
                    or 60
                )
            except Exception:
                pass
            # LLM 单次超时在 provider 的模型配置里，尽力读取，失败按常见默认 120s
            llm_to = 120.0
            try:
                client = self.ctx.provider_mgr.get_default_llm()
                mc = getattr(getattr(client, "model", None), "model_config", None) or {}
                llm_to = float(mc.get("timeout", 120) or 120)
            except Exception:
                pass
            need = llm_to + tool_to
            if ttl <= need:
                logger.warning(
                    "[MERGER] group_agent_lock_ttl_sec=%.0fs ≤ LLM超时(%.0fs)+工具超时(%.0fs)=%.0fs："
                    "一轮 agent（含工具循环）可能跑不完就被 TTL 强放锁，建议调大到 ≥600s",
                    ttl, llm_to, tool_to, need,
                )
        except Exception:
            pass

    def _ensure_session_send_wrap(self):
        """可重复调用：合并启用时强制安装/升级 ROUTE 包装。"""
        if not self.enabled:
            return
        tool_mgr = getattr(self.ctx, "tool_mgr", None)
        ss_tool = tool_mgr.tool_set.get("session_send") if tool_mgr is not None else None
        fn = getattr(ss_tool, "_func", None) if ss_tool is not None else None
        ver = getattr(fn, "_merger_session_send_version", 0) if fn else 0
        if (
            fn
            and getattr(fn, "_merger_session_send_wrapped", False)
            and ver >= self._SESSION_SEND_WRAP_VERSION
        ):
            self._session_send_wrapped = True
            return
        self._session_send_wrapped = False
        self._wrap_session_send_tool()

    def _bind_session_send_to_request(self, req: LLMRequest) -> bool:
        """
        关键：core 在 ON_LLM_REQUEST 之前就 build_tool_set()，
        会把当时的函数引用冻进 tool_set。必须把当前 req 里的
        session_send 工具也改成 ROUTE 函数，否则本轮仍跑旧直达逻辑。
        """
        self._ensure_session_send_wrap()
        tool_mgr = getattr(self.ctx, "tool_mgr", None)
        ss_tool = tool_mgr.tool_set.get("session_send") if tool_mgr is not None else None
        route_fn = getattr(ss_tool, "_func", None) if ss_tool is not None else None
        if not route_fn:
            return False
        if not route_fn or not getattr(route_fn, "_merger_session_send_wrapped", False):
            return False
        if getattr(route_fn, "_merger_session_send_version", 0) < self._SESSION_SEND_WRAP_VERSION:
            return False

        ts = getattr(req, "tool_set", None)
        if ts is None:
            return False
        tool = ts.get("session_send") if hasattr(ts, "get") else None
        if tool is None:
            return False

        # _LegacyFuncTool 使用 _func
        if hasattr(tool, "_func"):
            tool._func = route_fn
            return True
        # 其它 BaseTool：替换 execute
        async def _exec(event, *args, **kwargs):
            return await route_fn(event, *args, **kwargs)

        try:
            tool.execute = _exec  # type: ignore
            return True
        except Exception:
            return False


    def _wrap_session_send_tool(self):
        """
        合并模式接管 session_send = 跨会话请求路由：
        切换到目标会话并激活 LLM，目标侧带着合并上文继续执行。
        """
        tool_mgr = getattr(self.ctx, "tool_mgr", None)
        if tool_mgr is None or not hasattr(tool_mgr, "tool_set"):
            logger.warning("[MERGER] cannot wrap session_send: tool_mgr missing")
            return

        ss_tool = tool_mgr.tool_set.get("session_send")
        current = getattr(ss_tool, "_func", None) if ss_tool is not None else None
        if current is None:
            logger.warning(
                "[MERGER] session_send not registered yet; will retry on next llm_request"
            )
            return

        # 若已是最新 ROUTE 包装则跳过
        if (
            getattr(current, "_merger_session_send_wrapped", False)
            and getattr(current, "_merger_session_send_version", 0)
            >= self._SESSION_SEND_WRAP_VERSION
        ):
            self._session_send_wrapped = True
            return

        # 若当前是旧包装，尽量解包拿到更底层 original（没有则用当前函数）
        original = getattr(current, "_merger_session_send_original", None) or current

        plugin = self

        async def wrapped_session_send(event, target: str = "", description: str = "", **kwargs):
            target = (target or kwargs.get("target") or "").strip()
            description = description or kwargs.get("description") or ""
            source = ""
            try:
                source = getattr(event, "sid", "") or ""
            except Exception:
                source = ""

            if not target:
                return "failed: missing target"

            if source and source == target:
                return (
                    "Do not session_send to the current session; output xml directly here. "
                    "If a tool already returned an attachment path, send it with "
                    '<file type="record|image|file">path</file> in <msg>; '
                    "do not call session_send again for this session."
                )

            ttl = float(getattr(plugin, "session_send_dedup_sec", 0) or 0)
            now = time.time()
            # 无向去重键：A→B 与 B→A 同一对（防 TTL 窗口内来回乒乓）
            key = frozenset({source, target})
            # 跳数：本批次若是路由投递（含 ROUTE 标记），在其 hop 上 +1；
            # hop ≥ 上限由 route_cross_session_request 拒绝投递
            hop = 1
            try:
                blob = plugin._batch_text_blob(event)
                prev_hop = route_hop_of_text(blob)
                if prev_hop:
                    hop = prev_hop + 1
            except Exception:
                hop = 1
            if ttl > 0:
                expired = [
                    k for k, ts in plugin._session_send_dedup.items()
                    if now - ts > ttl
                ]
                for k in expired:
                    plugin._session_send_dedup.pop(k, None)
                last = plugin._session_send_dedup.get(key, 0)
                if last and (now - last) < ttl:
                    logger.info(
                        "[MERGER] dedupe session_send route %s -> %s (%.0fs left)",
                        source,
                        target,
                        ttl - (now - last),
                    )
                    mark_event_handoff(event, target)
                    return build_route_dedup_message(target)

            ok, msg = await route_cross_session_request(
                plugin.ctx,
                source_sid=source,
                target=target,
                description=description,
                logger=logger,
                hop=hop,
            )
            if ok:
                mark_event_handoff(event, target)
                if ttl > 0:
                    plugin._session_send_dedup[key] = now
            else:
                logger.error("[MERGER] route failed: %s", msg)
            return msg

        wrapped_session_send._merger_session_send_wrapped = True  # type: ignore
        wrapped_session_send._merger_session_send_version = (  # type: ignore
            self._SESSION_SEND_WRAP_VERSION
        )
        wrapped_session_send._merger_session_send_original = original  # type: ignore
        if ss_tool is not None and hasattr(ss_tool, "_func"):
            ss_tool._func = wrapped_session_send
        # target 示例按本机启用中的 adapter 动态生成，避免 LLM 照抄不存在的 qq 前缀
        target_examples = "target 从会话列表原样复制，勿自行拼接前缀"
        try:
            ads = list_enabled_adapters(self.ctx)
            if ads:
                a0 = ads[0][0]
                target_examples = (
                    f"target 如 {a0}:dm:123 / {a0}:gm:456"
                    "（务必从会话列表原样复制完整 target，勿自行拼接前缀）"
                )
        except Exception:
            pass
        try:
            desc_text = (
                "【合并模式·跨会话请求】切换到目标会话，带着合并上文继续执行。"
                "仅当 target ≠ 当前会话时使用；当前会话请直接输出 xml。"
                "用户说「去群里/去私聊/到某会话聊」或任务应在另一会话完成时，应主动调用。"
                f"{target_examples}。"
                "成功后任务交给目标会话；不要在源会话替目标执行业务工具；"
                "同一目标短时间勿重复调用。"
            )
            params_desc = "跨会话请求说明：将在目标会话执行的任务（写清做什么即可）。"
            mutated = False
            # 3.5.x 起 tool_set.to_list() 每次由 tool.get_schema() 现生成 dict，
            # 改临时 dict 是空操作 → 直接改工具实例上的 description/parameters。
            if ss_tool is not None and hasattr(ss_tool, "description"):
                ss_tool.description = desc_text
                params = getattr(ss_tool, "parameters", None)
                if isinstance(params, dict):
                    props = params.get("properties") or {}
                    if isinstance(props, dict) and isinstance(props.get("description"), dict):
                        props["description"]["description"] = params_desc
                mutated = True
            if not mutated:
                # 旧框架兼容：to_list() 返回持久 dict
                for td in tool_mgr.tool_set.to_list():
                    fn = td.get("function") or {}
                    if fn.get("name") == "session_send":
                        fn["description"] = desc_text
                        props = (fn.get("parameters") or {}).get("properties") or {}
                        if isinstance(props.get("description"), dict):
                            props["description"]["description"] = params_desc
                        break
        except Exception:
            pass

        self._session_send_wrapped = True
        logger.info(
            "[MERGER] session_send ROUTE v%s installed "
            "(route + handoff stop this event only; tool_set rebound each request)",
            self._SESSION_SEND_WRAP_VERSION,
        )






    def _migrate_settle_config(self) -> None:
        """把存量配置里的旧默认 settle（0.4）写回为 0（v2.8.1 改默认值）。

        只改这一个键、且只当当前值恰好是旧默认 0.4 时才动；任何异常都只 warning，
        运行时值早已按 0 生效，不影响功能。
        """
        self._settle_needs_migration = False
        try:
            import json
            from core.utils.path_utils import get_config_path

            path = get_config_path() / "plugins" / "kira_session_merger.json"
            if not path.exists():
                return
            data = json.loads(path.read_text(encoding="utf-8")) or {}
            sec = data.get("section_group_agent_queue")
            if not isinstance(sec, dict):
                return
            cur = sec.get("group_agent_settle_sec")
            try:
                cur_v = float(cur)
            except (TypeError, ValueError):
                return
            if abs(cur_v - 0.4) > 1e-9:
                return
            sec["group_agent_settle_sec"] = 0
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data, indent=4, ensure_ascii=False), encoding="utf-8")
            tmp.replace(path)
            logger.info(
                "[MERGER] 配置迁移：group_agent_settle_sec 0.4 → 0"
                "（落盘后立即调度下一批；如需缓冲可在 WebUI 改回）"
            )
        except Exception as e:
            logger.warning("[MERGER] settle 配置迁移写回失败（运行时已按 0 生效）: %s", e)

    async def terminate(self):
        bus = self._event_bus
        if bus is not None:
            try:
                bus.unsubscribe("session_memory_written", self._on_session_memory_written)
                bus.unsubscribe("session_memory_updated", self._on_session_memory_updated)
                bus.unsubscribe("session_deleted", self._on_session_deleted)
            except Exception:
                pass
            self._event_bus = None
        if self.observe_pool:
            try:
                self.observe_pool.flush(force=True)
            except Exception:
                pass
        self._unwrap_update_memory()
        if self.engine:
            try:
                self.engine.cancel_summary_tasks()
            except Exception:
                pass
        if self.summary_store is not None:
            try:
                self.summary_store.save()
            except Exception:
                pass
        if self.group_queue:
            try:
                self.group_queue.clear_all()
            except Exception:
                pass
        if self._group_sweeper_task and not self._group_sweeper_task.done():
            self._group_sweeper_task.cancel()
        self._group_sweeper_task = None
        for t in list(self._drain_tasks.values()):
            if t and not t.done():
                t.cancel()
        self._drain_tasks.clear()
        # 尽量恢复 session_send（若仍指向我们的包装则无法还原原函数，热重载会重建）
        self.engine = None
        self.timeline = None
        self.resolver = None
        self.history_svc = None
        self.observe_pool = None
        self.group_queue = None
        self._session_send_wrapped = False
        logger.info("会话合并已终止")

    # ── 组级 agent 队列：wrap 落盘 + 串行调度 ─────────────────

    def _wrap_update_memory(self):
        """在官方 update_memory 之后释放组锁并调度队列（等落盘）。"""
        sm = getattr(self.ctx, "session_mgr", None)
        if not sm or not hasattr(sm, "update_memory"):
            return
        if getattr(sm.update_memory, "_merger_memory_wrapped", False):
            self._memory_write_wrapped = True
            return
        if self._orig_update_memory is None:
            self._orig_update_memory = sm.update_memory

        plugin = self
        orig = self._orig_update_memory

        def _post_write(session, written_at: float = 0.0):
            try:
                if plugin.enabled and plugin.group_queue and plugin.resolver:
                    sid = str(session or "")
                    gid = plugin.resolver.resolve_group_id(sid)
                    if gid:
                        # 调度异步 drain（钩子在真实落盘之后执行）
                        try:
                            loop = asyncio.get_running_loop()
                            loop.create_task(
                                plugin._on_group_memory_written(sid, gid, written_at)
                            )
                        except RuntimeError:
                            pass
            except Exception:
                logger.exception("[MERGER queue] post update_memory hook failed")

        import inspect as _inspect
        if _inspect.iscoroutinefunction(orig):
            # 3.0 起 update_memory 已异步化：包装器必须同为 async，
            # 先 await 真实落盘，再触发组队列 drain。
            async def wrapped_update_memory(session, new_chunk, *args, **kwargs):
                try:
                    result = orig(session, new_chunk, *args, **kwargs)
                    if _inspect.isawaitable(result):
                        result = await result
                    return result
                finally:
                    # 写失败也要释放组锁，避免整组卡到 TTL
                    _post_write(session, time.time())
        else:
            # 2.x：同步实现保持同步包装（调用方不 await）
            def wrapped_update_memory(session, new_chunk, *args, **kwargs):
                try:
                    return orig(session, new_chunk, *args, **kwargs)
                finally:
                    _post_write(session, time.time())

        wrapped_update_memory._merger_memory_wrapped = True  # type: ignore
        sm.update_memory = wrapped_update_memory
        self._memory_write_wrapped = True
        logger.info("[MERGER queue] session_mgr.update_memory wrapped (release after disk write)")

    def _unwrap_update_memory(self):
        sm = getattr(self.ctx, "session_mgr", None)
        if not sm or not self._orig_update_memory:
            return
        try:
            if getattr(sm.update_memory, "_merger_memory_wrapped", False):
                sm.update_memory = self._orig_update_memory
        except Exception:
            pass
        self._memory_write_wrapped = False

    async def _on_session_memory_written(self, event):
        """框架会话记忆被写入：写入为空（用户清空会话）时丢弃该会话的摘要状态。

        外部写入（ADS/reboot/用户）后按 sid 失效镜像条目（pop + ts=0）：
        只设 ts=0 时，同秒内 chunk 数不变、updated_at 不变的内容改写（例如仅替换
        头部摘要）会被增量刷新误判为"没变化"而保留旧内容。
        """
        payload = getattr(event, "payload", None) or {}
        sid = payload.get("session")
        try:
            from .session_mirror import invalidate_mirror
            invalidate_mirror(getattr(self.ctx, "session_mgr", None), sid)
        except Exception:
            pass
        if sid and not payload.get("new_memory"):
            self._forget_session_state(sid)

    async def _on_session_memory_updated(self, event):
        # 追加写入（新消息入记忆）：只让镜像失效，摘要状态不动（这不是清空）。
        try:
            from .session_mirror import invalidate_mirror
            _p = getattr(event, "payload", None) or {}
            invalidate_mirror(getattr(self.ctx, "session_mgr", None), _p.get("session"))
        except Exception:
            pass

    async def _on_session_deleted(self, event):
        """框架会话被删除：丢弃该会话的累计摘要与暂存。

        自己 delete+重建（hard_write_through=false）触发的 session_deleted
        按指纹忽略一次；真实外部删除照常清理。
        """
        payload = getattr(event, "payload", None) or {}
        sid = payload.get("session")
        sm = getattr(self.ctx, "session_mgr", None)
        try:
            from .session_mirror import consume_own_delete, invalidate_mirror
            invalidate_mirror(sm, sid)
            if sid and consume_own_delete(sm, sid, payload.get("old_memory")):
                return
        except Exception:
            pass
        if sid:
            self._forget_session_state(sid)

    def _forget_session_state(self, sid: str) -> None:
        """同步清理某 sid 的累计摘要、预热暂存与后台任务。"""
        if self.engine:
            try:
                self.engine.forget_session(sid)
            except Exception:
                pass
        logger.info("[MERGER] session cleared/deleted: summary state dropped sid=%s", sid)

    async def _group_queue_sweeper(self):
        """周期兜底：组锁超过 TTL 仍未释放（批次未走到 update_memory / 异常中断）时强放并续跑队列。"""
        try:
            while True:
                await asyncio.sleep(5.0)
                if not self.enabled or not self.group_queue or not self.resolver:
                    continue
                try:
                    expired = self.group_queue.expired_groups()
                except Exception:
                    continue
                for gid in expired:
                    logger.warning(
                        "[MERGER queue] sweeper releasing expired group lock group=%s", gid
                    )
                    try:
                        await self.group_queue.release_if_active(
                            gid,
                            reason="ttl_sweeper",
                            schedule_fn=self._schedule_group_drain,
                            require_expired=True,
                        )
                    except Exception:
                        logger.exception("[MERGER queue] sweeper release failed group=%s", gid)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[MERGER queue] sweeper crashed")

    async def _on_group_memory_written(self, sid: str, group_id: str, written_at: float = 0.0):
        # 刚写入的会话立即刷新到镜像（单 sid 一次读），保证随后的组队列重放 /
        # 下一次合并能看到刚落盘的内容；其它会话沿用 TTL/事件失效即可。
        from .session_mirror import refresh_mirror_sid
        try:
            await refresh_mirror_sid(getattr(self.ctx, "session_mgr", None), sid)
        except Exception:
            pass
        if not self.group_queue:
            return
        await self.group_queue.on_memory_written(
            sid, group_id, schedule_fn=self._schedule_group_drain,
            written_at=written_at,
        )

    async def _schedule_group_drain(self, group_id: str):
        """落盘后 settle，再取出队首重放 batch。"""
        old = self._drain_tasks.get(group_id)
        if old and not old.done():
            return

        async def _run():
            try:
                settle = float(self.group_agent_settle_sec or 0)
                if settle > 0:
                    await asyncio.sleep(settle)
                await self._drain_group_queue(group_id)
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.exception("[MERGER queue] drain failed group=%s", group_id)
            finally:
                self._drain_tasks.pop(group_id, None)

        self._drain_tasks[group_id] = asyncio.create_task(_run())

    async def _drain_group_queue(self, group_id: str):
        if not self.group_queue or not self.enabled:
            return
        pending = await self.group_queue.pop_next_and_begin(group_id)
        if not pending:
            return

        try:
            batch = KiraMessageBatchEvent(
                **elements_kw(KiraMessageBatchEvent, pending.message_types or []),
                timestamp=int(time.time()),
                adapter=pending.adapter,
                session=pending.session,
                messages=list(pending.messages),
                # _qm_self：sustained-chat / default-chat(z) 的板队合并与 midflight 都把它视为
                # 「自发布重放」直接放行——原批次被组队列 stop 前可能已被它们登记为
                # in-flight，不带此标记会被它们再次拦截进 pending（stall 后才恢复）。
                extra={"_qm_self": True, "ksm_group_replay": True},
            )
            self.group_queue.authorize_event(batch.event_id)
            bus = getattr(self.ctx, "event_bus", None)
            if bus is None:
                logger.error(
                    "[MERGER queue] no event_bus; cannot replay sid=%s",
                    pending.sid,
                )
                await self.group_queue.force_release(
                    group_id, "no_event_bus", schedule_fn=self._schedule_group_drain
                )
                return

            logger.info(
                "[MERGER queue] replay batch sid=%s group=%s msgs=%d event=%s",
                pending.sid,
                group_id,
                len(pending.messages),
                batch.event_id,
            )
            # 发布后开始监听：若本批次在到达本插件之前就被别的插件 stop（批次阶段），
            # 提前释放组锁，不必干等 TTL（详见 group_agent_queue.schedule_replay_watch）
            self.group_queue.schedule_replay_watch(
                group_id,
                pending.sid,
                batch,
                published_at=time.time(),
                schedule_fn=self._schedule_group_drain,
            )
            await bus.publish(batch)
        except Exception:
            logger.exception(
                "[MERGER queue] replay failed sid=%s group=%s",
                pending.sid,
                group_id,
            )
            await self.group_queue.force_release(
                group_id, "replay_error", schedule_fn=self._schedule_group_drain
            )

    async def _release_group_for_event(self, event, reason: str) -> bool:
        """
        补充释放：仅当本 event 持有组锁且 agent 不会再跑到 update_memory 时调用。
        正常跑完仍以 update_memory 为主路径（等落盘后再调度）。
        """
        if not self.enabled or not self.group_queue or not self.resolver:
            return False
        if not self.enable_group_agent_queue:
            return False
        try:
            sid = getattr(event, "sid", None) or ""
            eid = str(getattr(event, "event_id", "") or "")
            if not sid:
                return False
            gid = self.resolver.resolve_group_id(sid)
            if not gid:
                return False
            return await self.group_queue.release_if_active(
                gid,
                sid=sid,
                event_id=eid,
                reason=reason,
                schedule_fn=self._schedule_group_drain,
            )
        except Exception:
            logger.exception("[MERGER queue] release_for_event failed reason=%s", reason)
            return False

    @on.im_batch_message(priority=Priority.LOW)
    @_on_batch_received(priority=Priority.LOW)
    async def on_batch_received_group_queue(self, event: KiraMessageBatchEvent, *_):
        """3.5.5+：在会话轮次锁/Prepare 之前，组忙时提前入队并 stop 本批次。

        只做「已确定组忙」的提前入队；组空闲时放行，由 on_im_batch_group_queue
        在 LOW 优先级走原 try_begin 占锁（避免在 Prepare 前占锁后被其它插件 stop
        而干等 TTL）。入队语义与原有路径完全一致（messages/session/adapter 保留）。
        """
        try:
            if not self.enabled or not self.group_queue or not self.resolver:
                return
            if not self.enable_group_agent_queue:
                return
            if getattr(event, "is_stopped", False):
                return
            _extra = getattr(event, "extra", None) or {}
            if (_extra.get("_subagent_stub") or getattr(event, "is_subagent_stub", False)
                    or _extra.get("_qm_self") or _extra.get("merger_handoff")):
                return
            sid = getattr(event, "sid", None) or ""
            if not sid:
                return
            gid = self.resolver.resolve_group_id(sid)
            if not gid:
                return
            if await self.group_queue.enqueue_if_busy(gid, sid, event):
                event.stop()
                logger.info(
                    "[MERGER queue] early deferred batch sid=%s group=%s event=%s",
                    sid,
                    gid,
                    getattr(event, "event_id", ""),
                )
        except Exception:
            logger.exception("[MERGER queue] on_batch_received failed")

    async def on_im_batch_group_queue(self, event: KiraMessageBatchEvent):
        """
        合并组串行：组内已有 agent 时，本 batch 入队并 stop，
        等当前会话 update_memory 后再重放（Q1，接近官方单窗口）。

        使用 LOW：core 在 is_stopped 后不再跑后续 handler。
        若用 HIGH 占锁后被其它插件 stop，会既不进 agent 也不 update_memory，
        只能干等 TTL。LOW 保证「只有 batch 仍将继续时才占锁」。
        """
        if not self.enabled or not self.group_queue or not self.resolver:
            return
        if not self.enable_group_agent_queue:
            return
        if event.is_stopped:
            return
        try:
            sid = getattr(event, "sid", None) or ""
            if not sid:
                return
            # 跨会话 ROUTE 注入的 batch 也走同一组锁，保证一条线
            gid = self.resolver.resolve_group_id(sid)
            if not gid:
                return
            ok = await self.group_queue.try_begin(gid, sid, event)
            if not ok:
                event.stop()
                logger.info(
                    "[MERGER queue] deferred batch sid=%s group=%s event=%s",
                    sid,
                    gid,
                    getattr(event, "event_id", ""),
                )
        except Exception:
            logger.exception("[MERGER queue] on_im_batch failed")




    # ── helpers ──────────────────────────────────────────────

    def _extract_text(self, event: KiraMessageEvent) -> str:
        return "".join(
            elem.text for elem in event.message.chain if isinstance(elem, Text)
        ).strip()

    def _command_user_allowed(self, event: KiraMessageEvent) -> bool:
        if not self.command_allowed_users:
            return True
        try:
            uid = str(event.message.sender.user_id)
            return uid in self.command_allowed_users
        except Exception:
            return True

    def _get_event_user_id(self, event: KiraMessageEvent) -> str:
        try:
            return str(event.message.sender.user_id)
        except Exception:
            return "unknown"

    def _get_event_user_name(self, event: KiraMessageEvent) -> str:
        try:
            return event.message.sender.nickname or "未知"
        except Exception:
            return "未知"

    def _reboot_all_user_allowed(self, event: KiraMessageEvent) -> bool:
        """参考 reboot_plugin：未开权限 / 白名单为空 → 放行。"""
        if not self.reboot_all_enable_permission:
            return True
        if not self.reboot_all_allowed_users:
            return True
        return self._get_event_user_id(event) in self.reboot_all_allowed_users

    def _reset_summary_user_allowed(self, event: KiraMessageEvent) -> bool:
        """手动重开命令白名单：未开权限 / 白名单为空 → 放行。"""
        if not self.reset_summary_enable_permission:
            return True
        if not self.reset_summary_allowed_users:
            return True
        return self._get_event_user_id(event) in self.reset_summary_allowed_users

    def _match_command(self, text: str, commands: List[str]) -> bool:
        if not text or not commands:
            return False
        t = text.strip().lower()
        for c in commands:
            if t == str(c).strip().lower():
                return True
        return False

    def _collect_all_merge_sids(self) -> List[str]:
        """收集所有参与合并的会话 sid（去重）。"""
        if not self.resolver:
            return []
        seen = set()
        ordered: List[str] = []
        try:
            for g in self.resolver.summarize() or []:
                for sid in g.get("members") or []:
                    s = str(sid).strip()
                    if s and s not in seen:
                        seen.add(s)
                        ordered.append(s)
        except Exception:
            logger.exception("[MERGER] collect merge sids failed")
        return ordered

    async def _clear_session_context(self, sid: str) -> bool:
        """清空单个会话上下文（**保留**会话标题/能力设置等元数据）。

        原为 delete_session 整删 —— 会把会话级能力开关一起抹掉；
        现两代都改为内容置空（对齐 reboot 的 memory_only 默认语义）：
        2.x write_memory(sid, [])；3.0 update_session(sid, content=[])。
        """
        sm = getattr(self.ctx, "session_mgr", None)
        if sm is None or not sid:
            return False
        from .session_mirror import sm_clear
        await sm_clear(sm, sid)
        return True

    async def _reply(self, sid: str, text: str):
        await self.ctx.send_message_chain(
            session=sid,
            chain=MessageChain([Text(text)]),
        )

    def _message_content_for_observe(self, event: KiraMessageEvent) -> str:
        msg = event.message
        s = getattr(msg, "message_str", None)
        if s:
            return str(s).strip()
        # fallback chain text
        parts = []
        try:
            for elem in msg.chain:
                if isinstance(elem, Text) and elem.text:
                    parts.append(elem.text)
                elif hasattr(elem, "repr"):
                    parts.append(str(elem.repr))
        except Exception:
            pass
        return " ".join(parts).strip()

    @staticmethod
    def _batch_text_blob(event: KiraMessageBatchEvent) -> str:
        parts = []
        for msg in getattr(event, "messages", None) or []:
            try:
                parts.append(getattr(msg, "message_str", None) or "")
            except Exception:
                pass
        return "\n".join(parts)

    @classmethod
    def _is_merge_route_request(cls, event: KiraMessageBatchEvent) -> bool:
        """本插件路由的跨会话请求：目标会话应合并上文并执行。"""
        return is_merge_route_request_text(cls._batch_text_blob(event))

    @classmethod
    def _is_legacy_official_cross_delivery(cls, event: KiraMessageBatchEvent) -> bool:
        """官方旧版 notice 模板（弱上下文二次生成）。"""
        text = cls._batch_text_blob(event)
        if not text:
            return False
        return (
            "跨会话消息" in text
            and "不需要再次调用跨会话工具" in text
            and not is_merge_route_request_text(text)
        )


    # ── observe unmentioned (do NOT change chat strategy) ────

    @on.im_message(priority=Priority.MEDIUM)
    async def on_im_message_observe(self, event: KiraMessageEvent):
        if not self.enabled or not self.observe_pool or not self.resolver:
            return
        try:
            # 不改 buffer/flush/discard
            if event.is_mentioned:
                return
            # 前置插件（S/Z 等）已 discard 的消息（拉黑/抑制）不进观察池
            if getattr(event, "process_strategy", "") == "discard":
                return
            # 不把跨会话路由 / 系统 notice 记入观察池
            try:
                if event.is_notice:
                    return
                mid = str(getattr(event.message, "message_id", "") or "")
                if mid in ("system_message", "system"):
                    return
            except Exception:
                pass
            sid = event.session.sid
            if not self.resolver.is_session_eligible(sid):
                return
            try:
                self_id = str(event.message.self_id or "")
                sender_id = str(event.message.sender.user_id) if event.message.sender else ""
                if self_id and sender_id and self_id == sender_id:
                    return
            except Exception:
                pass

            content = self._message_content_for_observe(event)
            if not content:
                return
            if is_merge_route_request_text(content):
                return
            if "跨会话消息" in content and "不需要再次调用跨会话工具" in content:
                return



            mid = str(getattr(event.message, "message_id", "") or "")
            ts = int(getattr(event.message, "timestamp", 0) or getattr(event, "timestamp", 0) or time.time())
            sender_id = ""
            sender_name = ""
            sender_card = ""
            group_name = ""
            try:
                if event.message.sender:
                    sender_id = str(event.message.sender.user_id or "")
                    sender_name = str(event.message.sender.nickname or "")
                    # 3.3.0 起群名片也进消息头；偷看要能说出「谁说的」。
                    sender_card = str(getattr(event.message.sender, "group_nickname", "") or "")
                if event.message.group:
                    group_name = str(getattr(event.message.group, "group_name", "") or "")
            except Exception:
                pass

            self.observe_pool.add(
                sid=sid,
                content=content,
                message_id=mid,
                timestamp=ts,
                sender_id=sender_id,
                sender_name=sender_name,
                sender_card=sender_card,
                group_name=group_name,
            )
        except Exception:
            if self.enable_debug_log:
                logger.exception("[observe] record failed")

    # ── commands ─────────────────────────────────────────────

    @on.im_message(priority=Priority.HIGH)
    async def on_im_message_commands(self, event: KiraMessageEvent):
        if not self.enabled:
            return

        text = self._extract_text(event)
        if not text:
            return

        sid = event.session.sid

        if self.enable_status_command and self._match_command(text, self.status_commands):
            if not self._command_user_allowed(event):
                await self._reply(sid, "❌ 权限不足")
                event.discard(force=True)
                event.stop()
                return
            await self._handle_status(sid)
            event.discard(force=True)
            event.stop()
            return

        if self.enable_preview_command and self._match_command(text, self.preview_commands):
            if not self._command_user_allowed(event):
                await self._reply(sid, "❌ 权限不足")
                event.discard(force=True)
                event.stop()
                return
            await self._handle_preview(sid)
            event.discard(force=True)
            event.stop()
            return

        if self.enable_reboot_all_command and self._match_command(
            text, self.reboot_all_commands
        ):
            await self._handle_reboot_all(event, sid)
            event.discard(force=True)
            event.stop()
            return

        if self.enable_reset_summary_command and self._match_command(
            text, self.reset_summary_commands
        ):
            await self._handle_reset_summary(event, sid)
            event.discard(force=True)
            event.stop()
            return

    async def _handle_reset_summary(self, event: KiraMessageEvent, sid: str):
        """压缩重开：立即压缩重开当前合并组（对齐 reboot_all 的命令形态）。"""
        user_id = self._get_event_user_id(event)
        user_name = self._get_event_user_name(event)

        if self.enable_debug_log:
            logger.info(
                "[MERGER] reset_summary cmd | user=%s(%s) | from=%s",
                user_name,
                user_id,
                sid,
            )

        if not self._reset_summary_user_allowed(event):
            if self.enable_debug_log:
                logger.info("[MERGER] reset_summary denied user=%s", user_id)
            await self._reply(sid, self.reset_summary_permission_denied_message)
            return

        if not self.engine or getattr(self.ctx, "session_mgr", None) is None:
            await self._reply(
                sid,
                self.reset_summary_error_message.format(error="合并引擎未初始化"),
            )
            return

        try:
            stats = await self.engine.manual_reset_with_summary(sid)
            if self.summarize_mode == "off":
                summary_part = ""
            elif stats.get("summarized"):
                summary_part = f"，其中 {stats['summarized']} 个已注入前情摘要"
            else:
                summary_part = "（无更早历史可摘要或摘要生成失败）"
            msg = self.reset_summary_success_message.format(
                count=stats.get("ok", 0),
                keep=stats.get("keep", self.merge_keep_turns),
                summary=summary_part,
            )
            if stats.get("fail"):
                msg = f"{msg}\n（失败 {stats['fail']} 个）"
            await self._reply(sid, msg)
            logger.warning(
                "[MERGER] reset_summary done by %s(%s): %s",
                user_name,
                user_id,
                stats,
            )
        except Exception as e:
            logger.error("[MERGER] reset_summary failed: %s", e)
            await self._reply(
                sid,
                self.reset_summary_error_message.format(error=str(e)),
            )

    async def _handle_reboot_all(self, event: KiraMessageEvent, sid: str):
        from .session_mirror import refresh_mirror
        try:
            await refresh_mirror(getattr(self.ctx, "session_mgr", None), force=True)
        except Exception:
            pass
        """清除所有参与合并的会话上下文（参考 reboot_plugin）。"""
        user_id = self._get_event_user_id(event)
        user_name = self._get_event_user_name(event)

        if self.enable_debug_log:
            logger.info(
                "[MERGER] reboot_all cmd | user=%s(%s) | from=%s",
                user_name,
                user_id,
                sid,
            )

        if not self._reboot_all_user_allowed(event):
            if self.enable_debug_log:
                logger.info("[MERGER] reboot_all denied user=%s", user_id)
            await self._reply(sid, self.reboot_all_permission_denied_message)
            return

        try:
            if getattr(self.ctx, "session_mgr", None) is None:
                await self._reply(
                    sid,
                    self.reboot_all_error_message.format(error="会话管理器不可用"),
                )
                return

            targets = self._collect_all_merge_sids()
            if not targets:
                await self._reply(
                    sid,
                    self.reboot_all_success_message.format(count=0),
                )
                return

            ok_count = 0
            fail_count = 0
            for target_sid in targets:
                try:
                    if await self._clear_session_context(target_sid):
                        ok_count += 1
                    else:
                        fail_count += 1
                except Exception as e:
                    fail_count += 1
                    logger.error(
                        "[MERGER] reboot_all delete failed sid=%s: %s",
                        target_sid,
                        e,
                    )

            # 软重启动态 keep / 跨会话去重一并清掉
            try:
                if self.engine and getattr(self.engine, "_soft_state", None):
                    self.engine._soft_state._dynamic_keep.clear()
                    self.engine._soft_state._last_reset.clear()
                    self.engine._soft_state._last_check.clear()
            except Exception:
                pass
            try:
                self._session_send_dedup.clear()
            except Exception:
                pass
            # 预热暂存/后台任务一并复位（防止旧谱系 pending 在清空后仍被收割）
            try:
                if self.engine:
                    self.engine.cancel_summary_tasks()
            except Exception:
                pass
            # 累计摘要存储一并清掉（防止旧摘要污染新会话）
            try:
                if self.summary_store is not None:
                    for target_sid in targets:
                        self.summary_store.pop(target_sid)
                    self.summary_store.save()
            except Exception:
                pass

            # 观察池一并清空（未点名缓存）
            try:
                if self.observe_pool and hasattr(self.observe_pool, "clear"):
                    self.observe_pool.clear()
                elif self.observe_pool and hasattr(self.observe_pool, "_data"):
                    self.observe_pool._data.clear()
            except Exception:
                pass
            try:
                if self.group_queue:
                    self.group_queue.clear_all()
            except Exception:
                pass

            msg = self.reboot_all_success_message.format(count=ok_count)
            if fail_count:
                msg = f"{msg}\n（失败 {fail_count} 个）"
            await self._reply(sid, msg)
            logger.warning(
                "[MERGER] reboot_all done by %s(%s): ok=%d fail=%d total=%d",
                user_name,
                user_id,
                ok_count,
                fail_count,
                len(targets),
            )
        except Exception as e:
            logger.error("[MERGER] reboot_all failed: %s", e)
            await self._reply(
                sid,
                self.reboot_all_error_message.format(error=str(e)),
            )

    async def _handle_status(self, sid: str):
        from .session_mirror import refresh_mirror
        try:
            await refresh_mirror(getattr(self.ctx, "session_mgr", None))
        except Exception:
            pass
        if not self.resolver or not self.engine:
            await self._reply(sid, "合并引擎未初始化")
            return
        gid = self.resolver.resolve_group_id(sid)
        if not gid:
            await self._reply(sid, f"当前会话 `{sid}` 未参与合并（enabled={self.enabled}）。")
            return
        members = self.engine._member_sids(sid)
        obs = self.observe_pool.stats() if self.observe_pool else {}
        lines = [
            "✅ 会话合并状态",
            f"- 当前会话: `{sid}`",
            f"- 合并组: `{gid}`",
            f"- 超限模式: {self.merge_reset_mode}",
            f"- 本次合并会话数: {len(members)} / max={self.max_merge_sessions}",
            f"- 最大合并轮数: {self.max_merged_chunks}",
            f"- token 上限: {self.merge_token_limit} / 保留轮数: {self.merge_keep_turns}",
            f"- 其他会话超时: {self.other_session_timeout}m (dm={self.other_session_timeout_private}, gm={self.other_session_timeout_group})",
            f"- 偷看概率: {self.unmentioned_probability}",
            f"- 观察池: sessions={obs.get('sessions', 0)} msgs={obs.get('messages', 0)}",
            "成员(超时过滤后):",
        ]

        for m in members[:40]:
            lines.append(f"  · {m}")
        if len(members) > 40:
            lines.append(f"  ... 共 {len(members)} 个")
        await self._reply(sid, "\n".join(lines))

    async def _handle_preview(self, sid: str):
        from .session_mirror import refresh_mirror
        try:
            await refresh_mirror(getattr(self.ctx, "session_mgr", None))
        except Exception:
            pass
        if not self.engine:
            await self._reply(sid, "合并引擎未初始化")
            return
        if not self.engine.should_merge(sid):
            await self._reply(sid, f"当前会话 `{sid}` 未参与合并。")
            return
        try:
            text = self.engine.preview(sid, limit=25)
            if len(text) > 3500:
                text = text[:3500] + "\n...(truncated)"
            await self._reply(sid, f"合并历史预览:\n{text}")
        except Exception as e:
            await self._reply(sid, f"预览失败: {e}")

    def _framework_relocates_dynamic(self) -> bool:
        """新框架且 dynamic_position=latest_user（默认）时，框架 assemble_prompt
        会自行把 sessions/chat_env/time 挪到当前 user 消息（原对象、kwargs 保留、
        persist=False、<system_reminder> 包裹），插件无需再挪 time。
        旧框架（无 DYNAMIC_PROMPT_NAMES）或用户关闭该开关时返回 False。"""
        try:
            from core.provider.llm_model import DYNAMIC_PROMPT_NAMES  # noqa: F401
        except Exception:
            return False
        try:
            pos = self.ctx.config.get_config(
                "bot_config.bot.dynamic_prompt_position", "latest_user"
            )
        except Exception:
            pos = "latest_user"
        return pos == "latest_user"

    def _move_time_to_tail(self, req: LLMRequest) -> bool:
        """保证 time 段以框架同款方式离开 system prompt、随当前消息走。

        - 新框架且 dynamic_position=latest_user：框架 assemble 会自行重定位
          （位置更优、kwargs 正确），插件直接让位；
        - 否则（旧框架或用户关闭框架开关）：插件复刻框架方式兜底——移动原
          Prompt 对象（保留 kwargs，{time_str} 正常格式化）、persist=False
          不落记忆、<system_reminder> 包裹插到 user_prompt 最前。
        幂等：已移动则跳过（与 ADS 同装时，先跑者生效）。
        """
        try:
            if self._framework_relocates_dynamic():
                return False
            sys_prompts = getattr(req, "system_prompt", None) or []
            time_p = None
            for p in sys_prompts:
                if getattr(p, "name", None) == "time":
                    time_p = p
                    break
            if time_p is None:
                return False
            from core.prompt_manager import Prompt

            sys_prompts.remove(time_p)
            # 复刻框架 relocate：移动原对象（kwargs 保留，时间正常格式化）
            # + persist=False 不落记忆 + <system_reminder> 包裹
            supports_persist = hasattr(time_p, "persist")
            if supports_persist:
                time_p.persist = False
            if supports_persist:
                req.user_prompt[:0] = [
                    Prompt("<system_reminder>", name="dynamic_context_start",
                           source="system", persist=False),
                    time_p,
                    Prompt("</system_reminder>", name="dynamic_context_end",
                           source="system", persist=False),
                ]
            else:
                # 过旧框架（无 persist 概念）：保持旧行为，仅挪 time 本体
                req.user_prompt.insert(0, time_p)
            return True
        except Exception:
            return False

    # ── core merge ───────────────────────────────────────────

    async def _ensure_mirror_fresh(self, event, req) -> None:
        """请求级镜像新鲜度校验（3.0）。

        TTL 1.5s 内如果别的插件（ADS / reboot）刚改过记忆，事件失效可能还没被调度；
        这里用当前请求的 messages 与镜像做一次轻量对账，不一致就强制刷新。
        请求级摘要注入（marker 开头）不在磁盘镜像里，对账时忽略。
        """
        sm = getattr(self.ctx, "session_mgr", None)
        if sm is None:
            return
        from .session_mirror import (
            is_legacy_sync_sm, peek_mirror, refresh_mirror_sid,
        )
        if is_legacy_sync_sm(sm):
            return
        sid = getattr(event, "sid", "") or ""
        if not sid:
            return

        data = (peek_mirror(sm) or {}).get(sid) or {}
        memory = data.get("memory") or []
        if self._mirror_req_mismatch(memory, req.messages or []):
            # 只刷新当前会话，不把全部会话内容重新拉一遍
            await refresh_mirror_sid(sm, sid)

    @staticmethod
    def _mirror_req_mismatch(memory, req_messages) -> bool:
        """镜像记忆 vs 请求 messages 是否不一致（请求级摘要注入两侧都忽略）。

        修复：旧实现只从 req 侧跳过 SUMMARY_MARKER，mirror 侧不跳过 →
        只要记忆头部有摘要（ADS/KSM/reboot 都会写），每次请求都判不一致并强制刷新。
        """
        def _fp(m):
            if isinstance(m, dict):
                role, c = m.get("role", ""), m.get("content", "")
            else:
                role, c = getattr(m, "role", ""), getattr(m, "content", "")
            text = c if isinstance(c, str) else str(c)
            return (role, text[:200])

        def _is_summary(m):
            if isinstance(m, dict):
                c = m.get("content", "")
            else:
                c = getattr(m, "content", "")
            return isinstance(c, str) and c.startswith(SUMMARY_MARKER)

        def _content(m):
            if isinstance(m, dict):
                return m.get("content", "")
            return getattr(m, "content", "")

        # 摘要头内容对比：镜像里有摘要、而请求头摘要与它不一致（例如 ADS 同秒内
        # 刚改写摘要头，事件还没被消费）→ 判不一致并刷新，避免合并视图同时出现
        # 旧的（来自镜像）和新的（来自请求）两份摘要。
        # 镜像没有摘要而请求有（ADS 请求级截断桥）不算不一致（磁盘本来就没有）。
        mirror_head = ""
        if memory and memory[0]:
            first = memory[0][0]
            if _is_summary(first):
                mirror_head = str(_content(first) or "")
        req_head = ""
        for m in req_messages or []:
            if _is_summary(m):
                req_head = str(_content(m) or "")
                break
        if mirror_head and mirror_head != req_head:
            return True

        mirror_flat = [
            m for c in (memory or []) for m in c
            if not _is_summary(m)
        ]
        req_flat = [m for m in (req_messages or []) if not _is_summary(m)]
        return [_fp(m) for m in mirror_flat] != [_fp(m) for m in req_flat]

    @on.llm_request(priority=Priority.LOW)
    async def on_llm_request(self, event: KiraMessageBatchEvent, req: LLMRequest, *_):
        if not self.enabled or not self.engine:
            return
        # 3.0 下先刷新会话镜像（2.x 直通不做事）；同步合并链路只读镜像
        from .session_mirror import refresh_mirror
        try:
            await refresh_mirror(getattr(self.ctx, "session_mgr", None))
        except Exception:
            pass
        # 外部插件刚改过记忆时，TTL 内镜像可能还是旧的：请求级对账
        try:
            await self._ensure_mirror_fresh(event, req)
        except Exception:
            pass

        # 缓存修复：time 段挪到队尾（幂等），让 system+记忆成为稳定前缀
        if self.move_time_to_tail:
            self._move_time_to_tail(req)

        try:
            bound = self._bind_session_send_to_request(req)
            if not bound and self.enable_debug_log:
                logger.warning("[MERGER] session_send not bound to current tool_set")
        except Exception:
            logger.exception("[MERGER] bind session_send to request failed")

        from core.prompt_manager import Prompt


        # 本插件路由的跨会话请求：合并上文 + 在目标会话执行
        if self._is_merge_route_request(event):
            try:
                if req.tool_set is not None:
                    req.tool_set.remove("session_send")
                tip = (
                    "\n[Session Merger] 跨会话请求：你已切换到本会话。"
                    "请结合合并后的对话上文，在本会话继续执行上文的任务。"
                    "不要 session_send 回源会话；不要反复 get_session_history 确认。"
                )

                for p in req.system_prompt or []:
                    if getattr(p, "name", None) in ("chat_env", "attention", "tools", "output"):
                        p.content = (getattr(p, "content", None) or "") + tip
                        break
                else:
                    req.system_prompt.append(
                        Prompt(tip, name="session_merger_route", source="kira_session_merger")
                    )
                ok = await self.engine.apply_to_request(event, req)
                logger.info(
                    "[MERGER] cross-session ROUTE execute sid=%s merged=%s",
                    getattr(event, "sid", ""),
                    ok,
                )
                # 观测性提示：路由目标是 QQ 官方适配器时，本轮由合成控制消息触发，
                # 没有新鲜 msg_id —— 被动回复窗口（5 分钟）可能已过期，发送若报
                # 40034005「msg_id已过期」属预期路径，由 fullmsg-bridge（v1.2.0+）
                # 的主动消息兜底接管；未装 bridge 时该消息会丢失，这里提前点破。
                try:
                    adapter = getattr(event, "adapter", None)
                    if adapter is not None and hasattr(adapter, "_group_reply_ids"):
                        logger.info(
                            "[MERGER] 目标会话走 QQ 官方适配器：本轮由跨会话控制消息触发，"
                            "被动 msg_id 可能已过期；发送失败时请确认已装 "
                            "KiraAI-qqbot-fullmsg-bridge-plugin（v1.2.0+，主动消息兜底默认开）"
                        )
                except Exception:
                    pass
            except Exception:
                logger.exception("[MERGER] route execute failed")
            return

        # 官方旧 notice：弱上下文，跳过合并并禁工具
        if self._is_legacy_official_cross_delivery(event):
            try:
                if req.tool_set is not None:
                    req.tool_set.remove("session_send", "get_session_history")
                try:
                    req.tool_choice = "none"
                except Exception:
                    pass
                tip = (
                    "\n[Session Merger] 旧版跨会话 notice：请仅根据本轮说明输出最终 xml；"
                    "禁止调用 session_send / get_session_history。"
                )
                for p in req.system_prompt or []:
                    if getattr(p, "name", None) in ("chat_env", "attention", "output"):
                        p.content = (getattr(p, "content", None) or "") + tip
                        break
                logger.info(
                    "[MERGER] legacy official cross notice sid=%s (no merge)",
                    getattr(event, "sid", ""),
                )
            except Exception:
                logger.exception("[MERGER] legacy cross guard failed")
            return

        try:
            # 本机 adapter 前缀示例（当前 event 的 sid 前缀最准）
            cur_prefix = ""
            try:
                cur_prefix = (getattr(event, "sid", "") or "").split(":", 1)[0]
            except Exception:
                cur_prefix = ""
            prefix_hint = (
                f"（本机示例：{cur_prefix}:gm:群号）" if cur_prefix else ""
            )
            tip2 = (
                "\n[Session Merger] session_send = 跨会话请求（合并模式）："
                "切换到目标会话，目标带着合并上文继续执行。\n"
                "### 何时应 session_send\n"
                "- 用户要求换会话，或任务须在另一会话完成\n"
                "### 行为\n"
                "- session_send(target, description=要在目标完成的事)；"
                "target 从会话列表原样复制，勿自行拼接前缀"
                f"{prefix_hint}；"
                "成功后勿在源会话替目标调业务工具；可简短确认也可不发；同一 target 一次即可\n"
                "### 不要 session_send\n"
                "- 目标就是当前会话 → 直接输出 xml / 在本会话调工具\n"
                "### get_session_history\n"
                "- 近期合并上下文已注入；需要更早平台真历史时再查；"
                "同一目标每回合最多 2 次；Rejected 后停止再查\n"
                "- 可用 since/until/user_id/keyword 定位（从最新往回扫再过滤）；"
                "返回头有「命中/扫描/覆盖/到最早」，未命中只能说"
                "「在扫描范围内未找到」\n"
            )
            for p in req.system_prompt or []:
                if getattr(p, "name", None) == "tools":
                    if "跨会话请求（合并模式）" not in (p.content or ""):
                        # 覆盖旧 tip 片段，避免重复堆叠
                        content = p.content or ""
                        if "[Session Merger] session_send" in content:
                            idx = content.find("\n[Session Merger] session_send")
                            if idx >= 0:
                                content = content[:idx]
                        p.content = content + tip2
                    break
        except Exception:
            pass

        try:
            ok = await self.engine.apply_to_request(event, req)
            if self.enable_debug_log:
                logger.info(
                    "[MERGER] on_llm_request sid=%s merged=%s",
                    getattr(event, "sid", ""),
                    ok,
                )
        except Exception:
            logger.exception("[session_merger] apply_to_request failed (swallowed)")

        # 本阶段已被 stop、不会进 agent/update_memory 时补放组锁
        if event.is_stopped:
            await self._release_group_for_event(event, "llm_request_stopped_no_agent")

    # ── 源会话交棒：仅停止「当前这条」agent 回合 ─────────────
    # event.stop() 作用在 KiraMessageBatchEvent 实例上，不锁会话、
    # 不影响同会话其他用户稍后的新消息 / 新 batch。

    @on.tool_result(priority=Priority.HIGH)
    async def on_tool_result_handoff(self, event: KiraMessageBatchEvent, tool_result, *_):
        """
        session_send 路由成功/去重后：只标记交棒，不在此处 stop。

        原因：core execute_tool 在 ON_TOOL_RESULT 里若 is_stopped 会立刻 return，
        且发生在把 tool_result 写入 resp 之前，会导致 session_send 结果丢失、
        历史里 tool_calls 对不齐。交棒结束放到 step_result（xml 已发出之后）。
        """
        if not self.enabled:
            return
        try:
            if tool_result is None:
                return
            text = getattr(tool_result, "text", None) or getattr(
                tool_result, "result_str", None
            ) or ""
            if not text and not isinstance(tool_result, str):
                text = str(tool_result)
            elif isinstance(tool_result, str):
                text = tool_result
            if not is_route_handoff_result(text):
                return
            mark_event_handoff(event)
            # 尽早停私聊输入状态（仅调增强实例方法，不改其源码）
            self._stop_qq_typing_if_any(event)
            logger.info(
                "[MERGER] handoff marked after session_send sid=%s "
                "(will stop after this step; this event only)",
                getattr(event, "sid", ""),
            )
        except Exception:
            if self.enable_debug_log:
                logger.exception("[MERGER] handoff tool_result failed")

    @on.step_result(priority=Priority.HIGH)
    async def on_step_result_handoff(self, event: KiraMessageBatchEvent, *_):
        """
        交棒后结束本轮 agent：本 step 若已有 xml 会先发出；
        不强制补话。不改 core / 其它插件源码。

        作用范围：仅当前 KiraMessageBatchEvent。
        """
        if not self.enabled:
            return
        try:
            if not event_has_handoff(event):
                return

            # 兼容当前版 QQ 增强：handoff 时 agent 仍带 tool_calls 结束，
            # 增强插件只在「无 tool 的最终 llm_response」停输入状态。
            # 这里只调用其已有 _stop_typing_loop，不修改增强插件文件。
            self._stop_qq_typing_if_any(event)

            if not event.is_stopped:
                event.stop()
                logger.info(
                    "[MERGER] handoff stop on step_result sid=%s "
                    "(no further agent steps; other users/new messages unaffected)",
                    getattr(event, "sid", ""),
                )
        except Exception:
            if self.enable_debug_log:
                logger.exception("[MERGER] handoff step_result failed")

    def _stop_qq_typing_if_any(self, event: KiraMessageBatchEvent) -> None:
        """
        兼容当前版 QQ 增强私聊「正在输入」：
        仅通过 plugin_mgr 拿到实例并调用其已有 _stop_typing_loop。
        不修改 QQ 增强 / KiraAI 本体源码。
        """
        try:
            sess = getattr(event, "session", None)
            if sess is None:
                return
            # 群聊增强本身不发 typing
            if getattr(sess, "session_type", "") == "gm":
                return
            # 源会话若是群，本轮 handoff 也无需停私聊 typing；
            # 目标私聊由目标会话自己的 llm 流程管理。
            # 若源是私聊且本轮 handoff 结束，则停源会话 typing。
            pm = getattr(self.ctx, "plugin_mgr", None)
            if not pm:
                return
            candidate_ids = (
                "kira-ai-plugin-qq-enhance",
                "kira-ai-plugin-qq-enhance-main",
                "qq-enhance",
            )
            inst = None
            for pid in candidate_ids:
                try:
                    if hasattr(pm, "get_plugin_inst"):
                        inst = pm.get_plugin_inst(pid)
                    if inst is None and hasattr(self.ctx, "get_plugin_inst"):
                        inst = self.ctx.get_plugin_inst(pid)
                    if inst is not None:
                        break
                except Exception:
                    continue
            if inst is None:
                instances = getattr(pm, "plugin_instances", None) or {}
                if isinstance(instances, dict):
                    for pid, p in instances.items():
                        pl = str(pid).lower()
                        if "qq-enhance" in pl or "qq_enhance" in pl:
                            inst = p
                            break
            if inst is None:
                return
            stop_fn = getattr(inst, "_stop_typing_loop", None)
            if callable(stop_fn):
                stop_fn(sess)
                logger.info(
                    "[MERGER] stopped QQ typing for sid=%s (compat, no enhance source change)",
                    getattr(event, "sid", ""),
                )
        except Exception:
            if self.enable_debug_log:
                logger.exception("[MERGER] stop QQ typing failed")

    @on.step_result(priority=Priority.LOW)
    async def on_step_result_continuous_compress(self, event, *_):
        """每次回复后检查是否需要继续后台压缩（阈值触发）。"""
        if not self.enabled or not self.engine:
            return
        from .session_mirror import refresh_mirror
        try:
            await refresh_mirror(getattr(self.ctx, "session_mgr", None))
        except Exception:
            pass
        try:
            sid = getattr(event, "sid", None) or getattr(
                getattr(event, "session", None), "sid", None
            )
            if not sid:
                return
            await self.engine.post_reply_continuous_compress(sid)
        except Exception:
            pass

    # ── history tool ─────────────────────────────────────────

    @register.tool(
        name="get_session_history",
        description=(
            "通过 OneBot 拉取群/私聊平台真历史（含更早记录、msg_id、图片 URL）。\n"
            "两种用法：\n"
            "1) 最近消息（默认）：不传任何定位参数，返回最近 count 条。\n"
            "2) 定位：传 since / until / user_id / keyword 中的任意一个，按条件查找。\n"
            "定位是从最新消息向更早翻页再本地过滤，返回头会给出「命中/扫描/覆盖/到最早」，"
            "据此判断是否值得继续扫。它是「倒带」不是「搜索索引」：最近几百到几千条很快，"
            "很久以前的消息可能够不着。\n"
            "没找到时只能说「在扫描范围内未命中」，绝不能说「群里没人说过」。\n"
            "合并模式下近期上下文已注入：仅在需要更早/平台侧记录时再查；"
            "同一目标每回合最多 2 次，返回 Rejected/Error 后禁止再调。\n"
            "session_id 从会话列表原样复制（adapter:gm:群号 / adapter:dm:对方号）。"
        ),
        params={
            "type": "object",
            "properties": {
                "session_id": {
                    "type": "string",
                    "description": "会话 ID：adapter:gm:123456 或 adapter:dm:789（从会话列表原样复制）或纯数字",
                },
                "count": {
                    "type": "integer",
                    "default": 20,
                    "description": "返回消息数量，建议 20-50，最少 5，最多 80",
                },
                "session_type": {
                    "type": "string",
                    "description": "可选：group/private/gm/dm；session_id 为纯数字时使用",
                },
                "since": {
                    "type": "string",
                    "description": "只返回此时间之后的消息。格式：2026-09-15 09:10 / 09-15 09:10 / 09:10 / 2026-09-15",
                },
                "until": {
                    "type": "string",
                    "description": "只返回此时间之前的消息，格式同 since",
                },
                "user_id": {
                    "type": "string",
                    "description": "只看这个人发的消息。填 QQ 号（多个逗号分隔），也可填群名片/昵称的一部分",
                },
                "keyword": {
                    "type": "string",
                    "description": "只看包含该关键词的消息（多个用空格或逗号分隔，任一命中即可）",
                },
                "offset": {
                    "type": "integer",
                    "default": 0,
                    "description": "跳过前 N 条命中结果，用于翻页查看后续命中",
                },
                "scan_limit": {
                    "type": "integer",
                    "description": "最多往回扫描多少条消息（默认 300）。命中不够时可加大，耗时随之增加",
                },
            },
            "required": ["session_id"],
        },
    )
    async def get_session_history(
        self,
        event: KiraMessageBatchEvent,
        session_id: str,
        count: int = 20,
        session_type: str = "",
        since: str = None,
        until: str = None,
        user_id: str = None,
        keyword: str = None,
        offset: int = 0,
        scan_limit: int = None,
        **_,
    ) -> str:
        if not self.enable_history_tool:
            return "历史查询工具已禁用。"
        if not self.history_svc:
            return "历史服务未初始化。"
        return await self.history_svc.get_session_history(
            event,
            session_id=session_id,
            count=count,
            session_type=session_type or None,
            merge_enabled=bool(self.enabled),
            since=since,
            until=until,
            user_id=user_id,
            keyword=keyword,
            offset=offset,
            scan_limit=scan_limit,
        )

    @on.after_xml_parse(priority=Priority.HIGH)
    async def debug_after_xml_parse(self, event: KiraMessageBatchEvent, message_chains: list):
        if not self.enable_send_debug_log:
            return
        logger.debug("[SendDebug] parsed chains=%d", len(message_chains))

    @on.message_sent(priority=Priority.HIGH)
    async def debug_message_sent(
        self, event: KiraMessageBatchEvent, chain: MessageChain, result: KiraIMSentResult
    ):
        if not self.enable_send_debug_log:
            return
        if result.ok:
            logger.debug("[SendDebug] ok message_id=%s", result.message_id)
        else:
            logger.warning("[SendDebug] fail err=%s", result.err)

    # ── API ──────────────────────────────────────────────────

    @register.api(method="GET", path="/groups", auth=True)
    async def api_get_groups(self) -> dict:
        if not self.resolver:
            return {"error": "not initialized"}
        return {
            "enabled": self.enabled,
            "max_merge_sessions": self.max_merge_sessions,
            "groups": self.resolver.summarize(),
            "observe": self.observe_pool.stats() if self.observe_pool else {},
        }

    @register.api(method="GET", path="/preview", auth=True)
    async def api_preview(self, sid: str = "") -> dict:
        if not self.engine:
            return {"error": "not initialized"}
        if not sid:
            return {"error": "missing sid"}
        try:
            text = self.engine.preview(sid, limit=50)
            return {"ok": True, "sid": sid, "preview": text}
        except Exception as e:
            return {"error": str(e)}

