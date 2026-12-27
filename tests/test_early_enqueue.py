# -*- coding: utf-8 -*-
"""3.5.5+ on.im_batch_received 早期入队：组忙时提前入队，组空闲不占锁。

Run: python3 tests/test_early_enqueue.py
"""
import asyncio
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

from group_agent_queue import GroupAgentQueue  # noqa: E402

results = []


def check(label, cond, detail=""):
    results.append((label, bool(cond)))
    print(("  PASS  " if cond else "  FAIL  ") + label
          + ((" — " + str(detail)) if (detail and not cond) else ""))


class FakeEvent:
    def __init__(self, eid, messages=None):
        self.event_id = eid
        self.is_stopped = False
        self.messages = list(messages if messages is not None else [object()])
        self.adapter = None
        self.session = None
        self.message_types = []


async def main():
    q = GroupAgentQueue(enabled=True, lock_ttl_sec=180, settle_sec=0, logger=None)
    gid = "g1"
    ev_a = FakeEvent("ev-a")
    ev_b = FakeEvent("ev-b", [object(), object()])
    ev_c = FakeEvent("ev-c")
    check("E1 空闲时 enqueue_if_busy 不占锁", (await q.enqueue_if_busy(gid, "sid-a", ev_a)) is False)
    check("E2 try_begin 正常占锁", (await q.try_begin(gid, "sid-a", ev_a)) is True)
    check("E3 组忙时 enqueue_if_busy 入队并返回 True",
          (await q.enqueue_if_busy(gid, "sid-b", ev_b)) is True)
    st = q._state(gid)
    check("E4 锁仍属原 sid、队列含新批次",
          st.running and st.active_sid == "sid-a" and len(st.queue) == 1
          and st.queue[0].sid == "sid-b" and len(st.queue[0].messages) == 2)
    # 重放授权批次不应被早期入队拦截
    q.authorize_event("ev-replay")
    ev_rep = FakeEvent("ev-replay")
    check("E5 已授权重放批次不早期入队", (await q.enqueue_if_busy(gid, "sid-a", ev_rep)) is False)
    q.consume_authorization("ev-replay")
    await q.release_if_active(gid, sid="sid-a", reason="test")
    check("E6 释放后组空闲，enqueue_if_busy 返回 False",
          (await q.enqueue_if_busy(gid, "sid-c", ev_c)) is False)
    q.clear_all()
    failed = [r for r in results if not r[1]]
    print("TOTAL %d/%d passed" % (len(results) - len(failed), len(results)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
