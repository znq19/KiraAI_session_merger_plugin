# -*- coding: utf-8 -*-
"""2.9.5 回归：组队列接线 / 原子硬重开 / 增量镜像 / subagent 过滤 / 口径统一 / 头部校验。"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import time
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = []


def check(label, cond, detail=""):
    RESULTS.append((label, bool(cond)))
    print(("  PASS  " if cond else "  FAIL  ") + label + ((" — " + str(detail)) if detail else ""))


def find_framework():
    for env in ("KIRA_FRAMEWORK_PATH", "KIRA_CORE_PATH"):
        v = os.environ.get(env)
        if v and (Path(v) / "core" / "plugin" / "__init__.py").exists():
            return Path(v).resolve()
    for name in ("KiraAI", "KiraAI-main", "kira_upstream"):
        p = ROOT.parent / name
        if (p / "core" / "plugin" / "__init__.py").exists():
            return p
    return None


FW = find_framework()
if FW is None:
    print("SKIP: 未找到 KiraAI 框架源码（设置 KIRA_FRAMEWORK_PATH）")
    sys.exit(0)

WORK = Path(tempfile.mkdtemp(prefix="ksm_295_"))
for sub in ("data/config", "data/memory", "data/plugin_data", "plugins"):
    (WORK / sub).mkdir(parents=True, exist_ok=True)
(WORK / "data/log.log").touch()
os.chdir(WORK)
sys.path.insert(0, str(FW))

from core.utils.path_utils import init_paths
init_paths(data_dir=str(WORK / "data"))
from core.chat.session_manager import SessionManager

if not hasattr(SessionManager, "update_session"):
    print("SKIP: 本套件针对 KiraAI 3.x（异步会话接口）")
    sys.exit(0)

from core.config import KiraConfig
from core.db.db_mgr import DatabaseManager
from core.db.service import DatabaseService
from core.chat.message_utils import KiraMessageBatchEvent
from core.chat import Session
from core.event_bus import EventBus
from core.statistics import Statistics
try:
    from core.plugin.manager import PluginManager
    from core.plugin.handlers import event_handler_reg, EventType
except ModuleNotFoundError:
    from core.plugin.plugin_registry import PluginManager
    from core.plugin.plugin_handlers import event_handler_reg, EventType
from core.agent.func_tool_manager import FuncToolManager

pkg = types.ModuleType("ksm_295")
pkg.__path__ = [str(ROOT)]
sys.modules["ksm_295"] = pkg


def load_mod(name):
    spec = importlib.util.spec_from_file_location(f"ksm_295.{name}", ROOT / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[f"ksm_295.{name}"] = mod
    spec.loader.exec_module(mod)
    return mod


async def main():
    me = load_mod("merge_engine")
    rp = load_mod("reset_policy")
    sm_mod = load_mod("session_mirror")
    ha_mod = load_mod("hard_reset")
    gr_mod = load_mod("group_resolver")
    an_mod = load_mod("anchor")
    cu_mod = load_mod("compat")
    gq_mod = load_mod("group_agent_queue")
    sum_mod = load_mod("summarizer")
    MergeEngine = me.MergeEngine

    cfg = KiraConfig()
    cfg["bot_config"]["bot"]["max_memory_length"] = 50
    dbm = DatabaseManager(f"sqlite+aiosqlite:///{WORK}/data/t.db")
    await dbm.init()
    db = DatabaseService(dbm)
    await db.init_tables()
    bus = EventBus(stats=Statistics(), event_queue=asyncio.Queue(), db=None)
    sm = SessionManager(db=db, kira_config=cfg, event_bus=bus)

    async def seed(sid, n, tag=""):
        for i in range(n):
            await sm.update_memory(sid, [
                {"role": "user", "content": f"[{tag}Q{i}]" + "问" * 80},
                {"role": "assistant", "content": f"[{tag}A{i}]" + "答" * 80},
            ])

    async def chunks_of(sid):
        s = await sm.get_session(sid, ensure_session=False)
        return [list(c) for c in (s.content if s else [])]

    # ── 1. 真 PluginManager 加载：group_queue 接线 + update_memory wrap ──
    pdir = WORK / "plugins" / "kira_session_merger"
    pdir.mkdir(parents=True)
    for f in ROOT.glob("*"):
        if f.suffix == ".py" or f.name in ("manifest.json", "schema.json", "icon.png"):
            shutil.copy(f, pdir / f.name)

    class FakeMP:
        def __init__(self): self.sent = []
        async def send_message_chain(self, session=None, chain=None): pass

    def make_ctx(pm):
        c = types.SimpleNamespace()
        c.session_mgr = sm; c.config = cfg; c.plugin_mgr = pm; c.event_bus = bus
        c.message_processor = FakeMP()
        c.provider_mgr = types.SimpleNamespace(get_default_llm=lambda **k: None)
        c.adapter_mgr = types.SimpleNamespace(get_adapters_info=lambda: [], get_adapter=lambda n: None)
        c.tool_mgr = FuncToolManager(cfg)
        c.get_plugin_data_dir = lambda: WORK / "data" / "plugin_data" / "ksm"
        c.get_llm_client = lambda *a, **k: None
        c.get_default_fast_llm_client = lambda: None
        c.get_default_llm_client = lambda: None
        async def _send(**kw): return None
        c.send_message_chain = _send
        return c

    cfg_dir = WORK / "data" / "config" / "plugins"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "kira_session_merger.json").write_text(json.dumps({
        "section_mode": {
            "enabled": True, "merge_all_groups": True, "merge_all_dms": True,
            "merge_groups_with_dms": True,
        },
        "section_group_agent_queue": {
            "enable_group_agent_queue": True, "group_agent_settle_sec": 0,
        },
        "section_summarize": {"summarize_mode": "sync"},
    }, ensure_ascii=False), encoding="utf-8")
    pm = PluginManager()
    ctx = make_ctx(pm)
    pm.ctx = ctx
    kw = {}
    try:
        import inspect as _in
        if "ctx" in _in.signature(pm.load_plugin_from_dir).parameters:
            kw["ctx"] = ctx
    except Exception:
        pass
    pid = await pm.load_plugin_from_dir(pdir, auto_install=False, **kw)
    inst = pm.plugin_instances.get(pid)
    check("A1 真加载 ready", inst is not None and pm.get_plugin_info(pid).status == "ready")
    check("H-1 group_queue 已实例化", getattr(inst, "group_queue", None) is not None,
          type(getattr(inst, "group_queue", None)).__name__)
    check("H-2 update_memory 已 wrap", bool(getattr(sm.update_memory, "_merger_memory_wrapped", False)))
    # update_memory 落盘后触发组队列释放路径
    sid_a, sid_b = "qq:dm:900001", "qq:gm:900002"
    await seed(sid_a, 1, "a")
    ev_a = KiraMessageBatchEvent(supported_elements=["text"], timestamp=0,
                                 session=Session(adapter_name="qq", session_type="dm", peer_id="900001"))
    ev_b = KiraMessageBatchEvent(supported_elements=["text"], timestamp=0,
                                 session=Session(adapter_name="qq", session_type="gm", peer_id="900002"))
    ev_b.messages = [types.SimpleNamespace(message_str="queued-msg", timestamp=0,
                                           message_id="m1", self_id="0", bot=None,
                                           sender=types.SimpleNamespace(user_id="1", nickname="u"))]
    gid = inst.resolver.resolve_group_id(sid_a)
    check("A2 可解析合并组", bool(gid), gid)
    ok_a = await inst.group_queue.try_begin(gid, sid_a, ev_a)
    ok_b = await inst.group_queue.try_begin(gid, sid_b, ev_b)
    check("H-3 组内第二个 batch 入队（try_begin=False）", ok_a and not ok_b)
    # 真实链路：update_memory（wrap）→ _on_group_memory_written → release → drain → replay publish
    await sm.update_memory(sid_a, [{"role": "user", "content": "POST"}, {"role": "assistant", "content": "OK"}])
    replayed = None
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            ev = await asyncio.wait_for(bus.event_queue.get(), max(0.05, deadline - time.monotonic()))
        except asyncio.TimeoutError:
            break
        if isinstance(ev, KiraMessageBatchEvent):
            replayed = ev
            break
    check("H-4 update_memory 后自动重放排队批次",
          replayed is not None and getattr(replayed, "sid", "") == sid_b,
          getattr(replayed, "sid", None))
    st = inst.group_queue._states.get(gid)
    check("H-4 重放后组锁由新批次持有", st is not None and st.running and st.active_sid == sid_b)
    # 兜底 sweeper：组锁过期后能释放并自动重放队列（不会永久滞留）
    await inst.group_queue.release_if_active(gid, reason="pre_h6")
    await asyncio.sleep(0.05)
    ev_c = KiraMessageBatchEvent(supported_elements=["text"], timestamp=0,
                                 session=Session(adapter_name="qq", session_type="dm", peer_id="900003"))
    ev_d = KiraMessageBatchEvent(supported_elements=["text"], timestamp=0,
                                 session=Session(adapter_name="qq", session_type="gm", peer_id="900004"))
    ev_d.messages = [types.SimpleNamespace(message_str="queued-d", timestamp=0,
                                           message_id="md", self_id="0", bot=None,
                                           sender=types.SimpleNamespace(user_id="1", nickname="u"))]
    ok_c = await inst.group_queue.try_begin(gid, "qq:dm:900003", ev_c)
    ok_d = await inst.group_queue.try_begin(gid, "qq:gm:900004", ev_d)
    st = inst.group_queue._states.get(gid)
    st.started_at = time.time() - inst.group_queue.lock_ttl_sec - 1
    check("H-6 过期组锁可被 sweeper 识别", gid in inst.group_queue.expired_groups())
    await inst.group_queue.release_if_active(
        gid, reason="ttl_sweeper", schedule_fn=inst._schedule_group_drain
    )
    replay_d = None
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        try:
            ev = await asyncio.wait_for(bus.event_queue.get(), 0.2)
        except asyncio.TimeoutError:
            break
        if isinstance(ev, KiraMessageBatchEvent) and getattr(ev, "sid", "") == "qq:gm:900004":
            replay_d = ev
            break
    check("H-6 sweeper 释放后自动重放排队批次", ok_c and not ok_d and replay_d is not None)
    check("H-6 重放批次带 _qm_self 标记（兼容 QueueMerge/midflight）",
          replay_d is not None and (getattr(replay_d, "extra", None) or {}).get("_qm_self") is True)
    await inst.group_queue.release_if_active(gid, reason="cleanup")
    if getattr(inst, "group_queue", None) is not None:
        inst.group_queue.clear_all()
    await pm.terminate(pid)
    check("H-5 terminate 后 update_memory 复原（不再 wrap）",
          not getattr(sm.update_memory, "_merger_memory_wrapped", False))
    check("H-5 terminate 后 group_queue 置空", getattr(inst, "group_queue", None) is None)

    # ── 2. M-5 计数口径统一（dict 消息也计 reasoning/list/tool_calls）──
    msg = {
        "role": "assistant",
        "content": [{"type": "text", "text": "甲" * 400}],
        "tool_calls": [{"id": "1", "type": "function", "function": {"name": "x", "arguments": "乙" * 400}}],
        "reasoning_content": "丙" * 300,
    }
    n_dict = rp.count_messages_tokens([msg], 2.0)
    n_obj = rp.count_messages_tokens([me.OpenAIMessage(**msg)], 2.0)
    check("M5 dict 与对象计数一致且包含 reasoning/list/tool_calls",
          n_dict == n_obj and n_dict > 500, f"dict={n_dict} obj={n_obj}")

    # ── 3. M-6 subagent 过滤 + M-4 增量镜像 ──
    s_im = "qq:gm:910001"
    await seed(s_im, 2, "im")
    # 插一个 kind=subagent 的会话（3.5.x create_subagent_session）
    if hasattr(sm, "create_subagent_session"):
        await sm.create_subagent_session(title="sub", parent_id=None)
    m = sm_mod.get_mirror(sm)
    await m.refresh(sm, force=True)
    keys = set(m.data.keys())
    check("M6 subagent 会话不进镜像", not any(k.startswith("subagent:") for k in keys))
    resolver = gr_mod.GroupResolver(session_mgr=sm, enabled=True, merge_all_groups=True, merge_all_dms=True)
    check("M6 GroupResolver 拒绝 subagent", not resolver.is_session_eligible("subagent:dm:sess_x"))
    check("M6 普通 IM 会话仍可合并", resolver.is_session_eligible(s_im))

    # 增量刷新：未变会话不重复读 content
    calls = {"get_session": 0, "get_sessions": 0}
    orig_gs = sm.get_sessions
    orig_g1 = sm.get_session
    async def _gs(*a, **k):
        calls["get_sessions"] += 1
        return await orig_gs(*a, **k)
    async def _g1(*a, **k):
        calls["get_session"] += 1
        return await orig_g1(*a, **k)
    sm.get_sessions = _gs
    sm.get_session = _g1
    m.ts = 0.0
    calls["get_session"] = 0
    await m.refresh(sm, force=True)
    check("M4 未变化时增量刷新不读任何 content", calls["get_session"] == 0, f"get_session={calls['get_session']}")
    await seed(s_im, 1, "new")
    sm_mod.invalidate_mirror(sm, s_im)
    calls["get_session"] = 0
    await m.refresh(sm, force=True)
    check("M4 变更会话才读 content", calls["get_session"] == 1 and m.data[s_im]["chunk_count"] == 3,
          f"get_session={calls['get_session']} chunks={m.data[s_im]['chunk_count']}")
    sm.get_sessions = orig_gs
    sm.get_session = orig_g1

    # ── 4. M-2 延迟硬重开按最新记忆应用（不覆盖期间 append）──
    sid_r = "qq:gm:920001"
    await seed(sid_r, 4, "r")
    summary_chunk = sum_mod.build_summary_chunk("SUM-STALE")
    defer_q = [("hard_reset", sid_r, 2, summary_chunk, True)]
    await sm.update_memory(sid_r, [{"role": "user", "content": "MEANWHILE-295"},
                                     {"role": "assistant", "content": "OK-295"}])
    await sm_mod.flush_deferred(sm, defer_q)
    ch = await chunks_of(sid_r)
    flat = [x for c in ch for x in c]
    check("M2 硬重开保留期间 append 的新回合",
          any("MEANWHILE-295" in str(x.get("content", "")) for x in flat))
    check("M2 硬重开融合摘要且 keep=2", sum_mod.is_summary_chunk(ch[0]) and len(ch) <= 3,
          f"chunks={len(ch)}")

    # ── 5. M-1 线程超时不再改 req（_build_apply_result 只返回数据）──
    from core.provider.llm_model import LLMRequest
    from core.agent.message import OpenAIMessage
    eng = MergeEngine(
        session_mgr=sm, resolver=resolver,
        timeline=types.SimpleNamespace(
            build=lambda *a, **k: [me.OpenAIMessage(role="user", content="MERGED-MSG")]
        ),
        observe_pool=None, max_merged_chunks=10, merge_token_limit=999999,
        merge_keep_turns=2, merge_reset_mode="soft", merge_check_interval_sec=0,
        chars_per_token=2.0, max_merge_sessions=8, ctx=ctx,
        summarize_mode="sync", summarize_model="", summarize_timeout_sec=5.0,
        enable_summary_logging=False, summary_store=None, cumulative_summary=True,
        write_through=True, merge_order_mode="time", merge_trigger_mode="tokens",
        merge_trigger_rounds=0, preheat_ratio=0.0, sync_wait_timeout=0,
        continuous_merge_strategy="append_then_merge", background_merge_timeout_sec=5.0,
        merge_timeout_sec=5.0, enable_window_anchor=False, logger=None,
    )
    rid = "qq:gm:930001"
    await seed(rid, 2, "x")
    ev_r = KiraMessageBatchEvent(supported_elements=["text"], timestamp=0,
                                 session=Session(adapter_name="qq", session_type="gm", peer_id="930001"))
    req = LLMRequest(messages=[OpenAIMessage(role="user", content="ORIG-REQ")])
    res = eng._build_apply_result(ev_r, list(req.messages))
    check("M1 线程构建不触碰 req", req.messages[0].content == "ORIG-REQ" and res is not None)
    if res:
        eng._apply_result_to_request(req, ev_r, res)
        check("M1 事件循环应用后 req 为合并结果（非空）",
              len(req.messages) == 1
              and getattr(req.messages[0], "content", "") == "MERGED-MSG",
              f"msgs={len(req.messages)}")

    # ── 6. L-3 摘要头两侧都忽略（不再永远判不一致）──
    sys.modules["plugins"] = sys.modules.get("plugins") or types.ModuleType("plugins")
    plugin_cls = None
    spec = importlib.util.spec_from_file_location("plugins.ksm_295_main", ROOT / "main.py")
    main_mod = importlib.util.module_from_spec(spec)
    sys.modules["plugins.ksm_295_main"] = main_mod
    # 以包相对导入方式加载：借 ksm_295 包
    spec2 = importlib.util.spec_from_file_location("ksm_295.main", ROOT / "main.py")
    main_mod = importlib.util.module_from_spec(spec2)
    sys.modules["ksm_295.main"] = main_mod
    spec2.loader.exec_module(main_mod)
    for obj in vars(main_mod).values():
        if isinstance(obj, type) and hasattr(obj, "_mirror_req_mismatch") and obj.__name__ != "MergeEngine":
            plugin_cls = obj
            break
    check("L3 找到插件类", plugin_cls is not None)
    if plugin_cls is not None:
        smsg = sum_mod.build_summary_chunk("HEAD")[0]
        memory = [[smsg, {"role": "user", "content": "u0"}, {"role": "assistant", "content": "a0"}]]
        req_msgs = [OpenAIMessage(**smsg), OpenAIMessage(role="user", content="u0"),
                    OpenAIMessage(role="assistant", content="a0")]
        check("L3 记忆与请求都有摘要头时判定一致",
              not plugin_cls._mirror_req_mismatch(memory, req_msgs))
        # 请求级额外桥接摘要（磁盘没有摘要）：两侧都忽略 → 仍一致
        req_msgs2 = [OpenAIMessage(role="user", content="[前情摘要|系统注入] x\nBRIDGE")] + req_msgs[1:]
        mem_no_summary = [[{"role": "user", "content": "u0"}, {"role": "assistant", "content": "a0"}]]
        check("L3 请求级桥接摘要不误判不一致",
              not plugin_cls._mirror_req_mismatch(mem_no_summary, req_msgs2))
        check("L3 真正消息不同仍判不一致",
              plugin_cls._mirror_req_mismatch(memory, [OpenAIMessage(role="user", content="DIFF")]))
        # 3.5.x 补丁：镜像旧摘要 vs 请求新摘要（同秒改写）必须判不一致，触发单 sid 刷新
        old_mem = [[smsg, {"role": "user", "content": "u0"}, {"role": "assistant", "content": "a0"}]]
        new_req = [OpenAIMessage(**sum_mod.build_summary_chunk("NEW-HEAD")[0]),
                   OpenAIMessage(role="user", content="u0"),
                   OpenAIMessage(role="assistant", content="a0")]
        check("L3 镜像旧摘要/请求新摘要判不一致",
              plugin_cls._mirror_req_mismatch(old_mem, new_req))
        # 镜像无摘要、请求有请求级桥接摘要：不算不一致（避免每请求刷库）
        mem_no_sum = [[{"role": "user", "content": "u0"}, {"role": "assistant", "content": "a0"}]]
        check("L3 镜像无摘要/请求仅桥接摘要不误判",
              not plugin_cls._mirror_req_mismatch(mem_no_sum, new_req))

    # ── 7. L-5 谱系：重开后旧 pending 被拒绝 ──
    sid_g = "qq:gm:940001"
    await seed(sid_g, 4, "g")
    gid_g = resolver.resolve_group_id(sid_g)
    eng._preheat_pending[sid_g] = {
        "fp": "x", "final": "OLD", "base": "", "compressed_len": 1,
        "anchor": [], "parts": ["OLD"], "background_tries": 0, "gen": 0,
    }
    old_gen = eng._reset_gen.get(sid_g, 0)
    eng._reset_gen[sid_g] = old_gen + 1
    f5, d5 = eng._preheat_status(sid_g, [{"role": "user", "content": "x"}], "", gid_g)
    check("L5 旧谱系 pending 被拒绝", f5 is None, f5)
    f5b, _ = eng._preheat_status(
        sid_g, [{"role": "user", "content": "x"}], "", gid_g, expected_gen=0
    )
    check("L5 传入重开前谱系时可接受旧 pending", f5b == "OLD", f5b)

    # P2a：immediate 现场生成成功的成员必须从 missing 剔除（不再重复 async 补写）
    sid_h = "qq:gm:960001"
    await seed(sid_h, 2, "h")
    gid_h = resolver.resolve_group_id(sid_h)
    eng_imm = MergeEngine(
        session_mgr=sm, resolver=resolver,
        timeline=types.SimpleNamespace(build=lambda *a, **k: []),
        observe_pool=None, max_merged_chunks=10, merge_token_limit=999999,
        merge_keep_turns=2, merge_reset_mode="hard", merge_check_interval_sec=0,
        chars_per_token=2.0, max_merge_sessions=8, ctx=ctx,
        summarize_mode="sync", summarize_model="", summarize_timeout_sec=5.0,
        enable_summary_logging=False, summary_store=None, cumulative_summary=True,
        write_through=True, merge_order_mode="time", merge_trigger_mode="tokens",
        merge_trigger_rounds=0, preheat_ratio=0.0, sync_wait_timeout=0,
        continuous_merge_strategy="immediate", background_merge_timeout_sec=5.0,
        merge_timeout_sec=5.0, enable_window_anchor=False, logger=None,
    )
    async def _fake_summarize_members(dropped_map, gid, head_map=None, preprocess=None):
        return {k: "IMM-SUM" for k in dropped_map}
    eng_imm._summarize_members = _fake_summarize_members
    fin_imm, miss_imm, _del_imm = await eng_imm._harvest_for_group_sync(
        {sid_h: [{"role": "user", "content": "x"}]}, gid_h, {}
    )
    check("P2a immediate 摘要成功成员不留在 missing",
          fin_imm.get(sid_h) == "IMM-SUM" and sid_h not in miss_imm,
          f"finals={list(fin_imm)} missing={list(miss_imm)}")

    # ── 8. M-3 _write_summary_to_memory 头部被改后拒绝覆盖 ──
    sid_w = "qq:gm:950001"
    await seed(sid_w, 2, "w")
    # 先让头部变成某个摘要，模拟重开后别人又写了新摘要
    await eng._write_summary_head_safe(sid_w, "", "NEW-HEAD", check_head=True)
    class _DummyEng:
        session_mgr = sm
        logger = None
    # 复用实例 eng 的方法：直接调用 _write_summary_to_memory（内部 check_head=True expected ""）
    await eng._write_summary_to_memory(sid_w, "OLD-SUMMARY-SHOULD-NOT-OVERWRITE", gid_g)
    ch_w = await chunks_of(sid_w)
    head_w = sum_mod.extract_summary_text(str(ch_w[0][0].get("content", "")))
    check("M3 头部已有新摘要时拒绝旧摘要覆盖", head_w == "NEW-HEAD", head_w)

    # ── 9. anchor 模板安全 / compat 目录扫描 / sweeper 不误放新锁 ──
    from core.prompt_manager import Prompt as _Prompt
    req_a = types.SimpleNamespace(system_prompt=[
        _Prompt("T: {{ chat_env['title'] }}", name="chat_env", source="system",
                render_template=True, chat_env={"title": "G"})
    ])
    ev_a = types.SimpleNamespace(
        sid="qq:gm:1",
        session=types.SimpleNamespace(session_type="gm", title="群{{ nope }}{% bad %}"),
        adapter=None,
    )
    an_mod.inject_window_anchor(req_a, ev_a, an_mod.DEFAULT_WINDOW_ANCHOR_PROMPT, True)
    rendered = "\n".join(p.to_string() for p in req_a.system_prompt)
    check("anchor 标题含 Jinja 语法不崩且按字面量输出",
          "群{{ nope }}{% bad %}" in rendered)
    check("anchor 独立 chat_env 动态块（render_template=False）",
          len(req_a.system_prompt) == 2
          and getattr(req_a.system_prompt[1], "name", "") == "chat_env"
          and getattr(req_a.system_prompt[1], "render_template", None) is False)

    fp = WORK / "fake_plugins"
    for dname, pid in (("ccs_dir", "KiraAI-ContextCondensation"),
                       ("hist_dir", "history_plugin"),
                       ("ads_dir", "auto_delete_session")):
        d = fp / dname
        d.mkdir(parents=True, exist_ok=True)
        (d / "manifest.json").write_text(json.dumps({"plugin_id": pid}), encoding="utf-8")

    class _FakePM:
        plugin_dir = fp
        plugin_instances = {}
        def has_plugin(self, pid): return False
        def is_plugin_enabled(self, pid): return True

    check("compat 目录扫描找到未加载的 CCS",
          cu_mod.find_ccs_plugin_id(_FakePM()) == "KiraAI-ContextCondensation")
    check("compat 目录扫描找到 history_plugin",
          cu_mod._find_plugin_id_on_disk(_FakePM(), (cu_mod.HISTORY_PLUGIN_ID,)) == "history_plugin")
    check("compat 目录扫描找到 ADS",
          cu_mod._find_plugin_id_on_disk(_FakePM(), (cu_mod.ADS_PLUGIN_ID,)) == "auto_delete_session")

    gq = gq_mod.GroupAgentQueue(enabled=True, lock_ttl_sec=180, settle_sec=0)
    ev_x = types.SimpleNamespace(event_id="e_fresh", messages=[types.SimpleNamespace(message_str="x")],
                                 adapter=None, session=None, supported_elements=["text"])
    ok_x = await gq.try_begin("qq:all", "qq:dm:1", ev_x)
    rel_fresh = await gq.release_if_active("qq:all", reason="sweeper", require_expired=True)
    check("sweeper require_expired=True 不误放未过期新锁",
          ok_x and rel_fresh is False and gq._states["qq:all"].running)
    # 延迟到达的旧 update_memory 释放（written_at 早于当前锁 started_at）不误放新锁
    rel_stale = await gq.release_if_active("qq:all", sid="qq:dm:1", reason="memory_written",
                                           written_at=time.time() - 5)
    check("延迟的旧 memory_written 不误放新锁",
          rel_stale is False and gq._states["qq:all"].running)
    rel_now = await gq.release_if_active("qq:all", sid="qq:dm:1", reason="memory_written",
                                         written_at=time.time() + 0.01)
    check("当前写入的 memory_written 可正常放锁", rel_now is True)
    await gq.release_if_active("qq:all", reason="cleanup")
    check("compat 空 plugin_dir 不扫 CWD",
          cu_mod._find_plugin_id_on_disk(types.SimpleNamespace(plugin_dir="", has_plugin=lambda p: False), ("X",)) is None)
    _cwd_old = os.getcwd()
    _fake_cwd = WORK / "fake_cwd"
    (_fake_cwd / "xdir").mkdir(parents=True, exist_ok=True)
    (_fake_cwd / "xdir" / "manifest.json").write_text(
        json.dumps({"plugin_id": "X"}), encoding="utf-8")
    try:
        os.chdir(_fake_cwd)
        check("compat 空 plugin_dir 不误扫当前工作目录 manifest",
              cu_mod._find_plugin_id_on_disk(types.SimpleNamespace(
                  plugin_dir="", has_plugin=lambda p: False), ("X",)) is None)
    finally:
        os.chdir(_cwd_old)

    # ── 10. F3 flush_deferred 取消安全（逐条出队，未处理项留在队列）──
    saved_flush = sm_mod._flush_hard_reset
    async def _cancel_first(*a, **k):
        raise asyncio.CancelledError()
    sm_mod._flush_hard_reset = _cancel_first
    dq = [("hard_reset", "qq:gm:990001", 1, None, True),
          ("hard_reset", "qq:gm:990002", 1, None, True)]
    got_cancel = False
    try:
        await sm_mod.flush_deferred(sm, dq)
    except asyncio.CancelledError:
        got_cancel = True
    sm_mod._flush_hard_reset = saved_flush
    check("F3 flush 取消时未处理项保留（不丢剩余写）", got_cancel and len(dq) == 2, f"cancel={got_cancel} left={len(dq)}")

    # ── 11. F1 镜像缺条目 ≠ 空会话；hard+async 期望头为空不丢旧累计摘要 ──
    sid_f1 = "qq:gm:990101"
    await seed(sid_f1, 2, "f1")
    sm_mod.invalidate_mirror(sm, sid_f1)  # 模拟刚硬重开写完后的镜像失效
    # _resolve_base(preserve_store=True) 在镜像缺失时仍保留累计 store
    tmp_store = types.SimpleNamespace(data={"qq:gm:990101": "KEEP-ME"},
        sync_with_head=lambda sid, head, session_has_messages=True: ("KEEP-ME" if session_has_messages else ""))
    eng_keep = types.SimpleNamespace(summary_store=tmp_store, cumulative_summary=True,
        _session_has_messages=lambda sid: False)
    kept_base = MergeEngine._resolve_base(eng_keep, sid_f1, "qq:all_merged", "", preserve_store=True)
    check("F1 镜像缺失时 _resolve_base(preserve_store=True) 保留 store",
          kept_base == "KEEP-ME", kept_base)

    class _FakeStore:
        def __init__(self):
            self.data = {"qq:gm:990101": "OLD-SUM-KEEP"}
        def get(self, sid): return self.data.get(sid, "")
        def set(self, sid, v): self.data[sid] = v
        def pop(self, sid): self.data.pop(sid, None)
        def save(self): pass
        def sync_with_head(self, sid, head, session_has_messages=True):
            if head:
                self.data[sid] = head
            elif not session_has_messages:
                self.data.pop(sid, None)
            return self.data.get(sid, "")

    fake_store = _FakeStore()
    eng_f1 = MergeEngine(
        session_mgr=sm, resolver=resolver,
        timeline=types.SimpleNamespace(build=lambda *a, **k: []),
        observe_pool=None, max_merged_chunks=10, merge_token_limit=999999,
        merge_keep_turns=2, merge_reset_mode="hard", merge_check_interval_sec=0,
        chars_per_token=2.0, max_merge_sessions=8, ctx=ctx,
        summarize_mode="async", summarize_model="", summarize_timeout_sec=5.0,
        enable_summary_logging=False, summary_store=fake_store, cumulative_summary=True,
        write_through=True, merge_order_mode="time", merge_trigger_mode="tokens",
        merge_trigger_rounds=0, preheat_ratio=0.0, sync_wait_timeout=0,
        continuous_merge_strategy="append_then_merge", background_merge_timeout_sec=5.0,
        merge_timeout_sec=5.0, enable_window_anchor=False, logger=None,
    )
    # 硬重开后：记忆头部为空（只有保留轮次），store 仍保存旧累计摘要
    await sm.update_session(sid_f1, content=[[{"role": "user", "content": "q1"},
                                               {"role": "assistant", "content": "a1"}]])
    sm_mod.invalidate_mirror(sm, sid_f1)
    orig_sum = me.summarize_history
    async def _fake_sum(*a, **k): return "DELTA-NEW"
    orig_merge = eng_f1._merge_final
    async def _fake_merge(sid, base, delta): return f"{base}|{delta}" if base else (delta or "")
    me.summarize_history = _fake_sum
    eng_f1._merge_final = _fake_merge
    eng_f1._schedule_async_summaries(
        {sid_f1: [{"role": "user", "content": "old dropped"}]},
        "qq:all_merged",
        {sid_f1: "OLD-SUM-KEEP"},
        expected_heads={sid_f1: ""},
    )
    t_f1 = eng_f1._summary_tasks.get(sid_f1)
    if t_f1 is not None:
        await t_f1
    me.summarize_history = orig_sum
    eng_f1._merge_final = orig_merge
    ch_f1 = await chunks_of(sid_f1)
    head_f1 = str(ch_f1[0][0].get("content", "")) if ch_f1 and ch_f1[0] else ""
    check("F1 hard+async 旧累计摘要保留并成功写入空摘要头",
          "OLD-SUM-KEEP" in head_f1 and "DELTA-NEW" in head_f1
          and "OLD-SUM-KEEP" in fake_store.get(sid_f1),
          f"head={head_f1[-50:]} store={fake_store.get(sid_f1)[:30]}")

    # P2：重开写回时未生成摘要的成员不得被 pop 掉旧累计 store
    _st_data = {"a": "OLD-A"}
    _fake_store = types.SimpleNamespace(
        data=_st_data,
        set=lambda k, v: _st_data.__setitem__(k, v),
        pop=lambda k: _st_data.pop(k, None),
        save=lambda: None,
    )
    _eng_p2 = types.SimpleNamespace(cumulative_summary=True, summary_store=_fake_store)
    me.MergeEngine._update_store_after_reset(_eng_p2, ["a", "b"], {"a": ""})
    check("P2 未生成摘要成员保留旧 store（不提前 pop）",
          _st_data.get("a") == "OLD-A" and "b" not in _st_data, _st_data)

    # P3：任务 finally 身份守卫（源码级防回归：去掉任一守卫会立刻失败）
    _me_src = Path(me.__file__).read_text(encoding="utf-8")
    check("P3 任务 finally 身份守卫齐全（>=4 处 current_task）",
          _me_src.count("is asyncio.current_task()") >= 4,
          _me_src.count("is asyncio.current_task()"))

    print("=" * 60)
    failed = [r for r in RESULTS if not r[1]]
    # ── KSM 自删指纹保护（hard_write_through=false）──
    _sm_fp = sm_mod
    sid_own = "qq:gm:970099"
    old_chunks = [[{"role": "user", "content": "OLD-KSM"}]]
    _sm_fp.record_own_delete(sm, sid_own, old_chunks)
    check("自删指纹命中一次", _sm_fp.consume_own_delete(sm, sid_own, old_chunks) is True)
    check("自删指纹只消费一次", _sm_fp.consume_own_delete(sm, sid_own, old_chunks) is False)


    print(f"TOTAL {len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    return 1 if failed else 0


try:
    rc = asyncio.run(main())
finally:
    shutil.rmtree(WORK, ignore_errors=True)
sys.exit(rc)
