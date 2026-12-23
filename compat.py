from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

HISTORY_PLUGIN_ID = "history_plugin"
ADS_PLUGIN_ID = "auto_delete_session"

# ContextCondensation（CCS）候选 id（目录名可能带 -main 等后缀）
CCS_CANDIDATE_IDS = (
    "KiraAI-ContextCondensation",
    "KiraAI-ContextCondensation-main",
    "context_condensation",
    "context-condensation",
    "ContextCondensation",
)


def _find_plugin_id_on_disk(plugin_mgr, candidate_ids, fuzzy_token: str = "") -> Optional[str]:
    """3.x 按 os.listdir 逐个 load+init：排在后面的插件在 initialize 时可能还没被发现。
    扫描 plugins 目录的 manifest.json 找 plugin_id，提前禁用即可与加载顺序无关。"""
    try:
        raw_dir = str(getattr(plugin_mgr, "plugin_dir", "") or "").strip()
        if not raw_dir:
            return None  # 缺属性时不要退化成 Path("") == CWD 扫描
        pdir = Path(raw_dir)
        if not pdir.is_dir():
            return None
        for child in pdir.iterdir():
            if not child.is_dir():
                continue
            mp = child / "manifest.json"
            if not mp.is_file():
                continue
            try:
                pid = str(json.loads(mp.read_text(encoding="utf-8")).get("plugin_id") or "")
            except Exception:
                continue
            if not pid:
                continue
            if pid in candidate_ids:
                return pid
            if fuzzy_token and fuzzy_token in pid.lower().replace("-", "").replace("_", ""):
                return pid
    except Exception:
        pass
    return None


def find_ccs_plugin_id(plugin_mgr) -> Optional[str]:
    """候选 id 精确匹配 + 模糊扫描。"""
    if not plugin_mgr:
        return None
    try:
        for pid in CCS_CANDIDATE_IDS:
            if plugin_mgr.has_plugin(pid):
                return pid
        for attr in ("plugin_instances", "plugins", "_plugins"):
            d = getattr(plugin_mgr, attr, None)
            if isinstance(d, dict):
                for key in d:
                    norm = str(key).lower().replace("-", "").replace("_", "")
                    if "contextcondensation" in norm:
                        return str(key)
        found = _find_plugin_id_on_disk(plugin_mgr, CCS_CANDIDATE_IDS, "contextcondensation")
        if found:
            return found
    except Exception:
        pass
    return None


async def handle_ccs_conflict(plugin_mgr, policy: str, logger) -> str:
    """
    与 CCS 的互斥处理。返回 "none" | "ccs_disabled" | "self_disabled"。

    为什么 soft 模式也要互斥：KSM 在 Priority.LOW 改写 req.messages 为合并视图，
    CCS 的钩子在 LOW-1（更后）会把跨会话混合内容镜像进自己的缓存，
    周期触发时再通过 write_memory 写回本 sid 磁盘 → 跨会话污染落盘。
    """
    policy = (policy or "disable_ccs").strip().lower()
    pid = find_ccs_plugin_id(plugin_mgr)
    if not pid:
        return "none"
    try:
        if not plugin_mgr.is_plugin_enabled(pid):
            return "none"
    except Exception:
        return "none"

    if policy == "ignore":
        if logger:
            logger.warning(
                "[session_merger] 检测到 %s 已启用（ccs_conflict_policy=ignore）："
                "CCS 会把合并视图写入会话磁盘，可能跨会话污染，建议只保留一个",
                pid,
            )
        return "none"

    if policy == "disable_self":
        if logger:
            logger.warning(
                "[session_merger] 检测到 %s 已启用，按策略 disable_self：合并功能本次不生效",
                pid,
            )
        return "self_disabled"

    try:
        await plugin_mgr.set_plugin_enabled(pid, False)
        if logger:
            logger.warning(
                "[session_merger] 已自动禁用 %s（ccs_conflict_policy=disable_ccs）："
                "KSM 2.0 已吸收其累积压缩设计，请不要再同时启用",
                pid,
            )
        return "ccs_disabled"
    except Exception as e:
        if logger:
            logger.warning("[session_merger] 禁用 %s 失败: %s；两插件并行可能冲突", pid, e)
        return "none"



async def log_compat_status(plugin_mgr, logger) -> None:
    """启动时简要打印相关插件开关状态。"""
    if not plugin_mgr or not logger:
        return
    try:
        ads = plugin_mgr.has_plugin(ADS_PLUGIN_ID) and plugin_mgr.is_plugin_enabled(ADS_PLUGIN_ID)
        hist = plugin_mgr.has_plugin(HISTORY_PLUGIN_ID) and plugin_mgr.is_plugin_enabled(HISTORY_PLUGIN_ID)
        logger.info(
            "[session_merger] compat: ADS=%s history_plugin=%s",
            "on" if ads else "off",
            "on" if hist else "off",
        )
    except Exception as e:
        logger.warning("[session_merger] compat log failed: %s", e)



async def maybe_disable_history_plugin(plugin_mgr, enabled: bool, logger=None) -> None:
    if not enabled or not plugin_mgr:
        return
    try:
        pid = HISTORY_PLUGIN_ID
        exists = plugin_mgr.has_plugin(pid) or bool(
            _find_plugin_id_on_disk(plugin_mgr, (HISTORY_PLUGIN_ID,))
        )
        if exists and plugin_mgr.is_plugin_enabled(pid):
            await plugin_mgr.set_plugin_enabled(pid, False)
            if logger:
                logger.info(
                    "[session_merger] disabled history_plugin (tool overlap with get_session_history)"
                )
    except Exception as e:
        if logger:
            logger.warning("[session_merger] failed to disable history_plugin: %s", e)


async def maybe_disable_ads(plugin_mgr, enabled: bool, logger=None) -> None:
    """仅当用户显式开启 auto_disable_ads（或 hard 模式）时调用。"""
    if not enabled or not plugin_mgr:
        return
    try:
        pid = ADS_PLUGIN_ID
        exists = plugin_mgr.has_plugin(pid) or bool(
            _find_plugin_id_on_disk(plugin_mgr, (ADS_PLUGIN_ID,))
        )
        if exists and plugin_mgr.is_plugin_enabled(pid):
            await plugin_mgr.set_plugin_enabled(pid, False)
            if logger:
                logger.warning(
                    "[session_merger] disabled auto_delete_session "
                    "(hard reset / auto_disable_ads)"
                )
    except Exception as e:
        if logger:
            logger.warning("[session_merger] failed to disable ADS: %s", e)

