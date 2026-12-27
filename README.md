# 会话合并与互通（KSM） · kira_session_merger

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/znq19/KiraAI_session_merger_plugin)

**版本 2.9.6** · 适用于 KiraAI `core >= 2.29.6`（含 v2.34.2、3.0 全系列）

> 装上它，你的 AI 在哪个群、哪个私聊都是**同一个人**——记得跨会话的经历，分得清"现在在跟谁说话"。
>
> 内置的 `get_session_history` 还能**按时间段 / 用户 / 关键词定位历史消息**（v2.8.0 新增）。

---

## 这是什么？

KiraAI 默认行为：**每个群聊、每个私聊各自独立记忆**，换一个窗口就像换了一个分身，完全不知道刚才在别处说过什么。

这个插件让 AI 拥有**统一人格**。它不另建数据库，而是：

1. 每次回答前，从各会话的官方记忆中各取最近几轮，按时间拼成一条线
2. 告诉 AI 现在在哪个窗口（防止串台）
3. 可选"偷看"未 @ 的消息（像真人刷手机）
4. 把"去私聊/去群里"变成真正的跨窗口路由

**一句话：一个大脑 + 一条时间线 + 组内排队执行。**

> **兼容性（v2.9.0）**：支持 KiraAI 2.29.6+ 与 **3.0 全系列**（含 v3.0.0-rc.1；特征识别，不绑版本号）：
> - 3.0 rc.1 起官方会话记忆改为 SQLite + 全异步接口，本插件新增 `session_mirror.py` 双世代会话层：同步合并链路读「会话镜像」（异步入口预热、TTL 节流），写走 `update_session` upsert（**重开/清空照旧保留会话标题与能力设置**，不再整删）；线程区写入经延迟队列由异步方冲刷（超时僵尸线程也有完成回调兜底）。
> - 新特性：**跨适配器合并**（`merge_across_adapters`，默认关）。开启后所有适配器的会话并入同一组——典型用法是把 webui 内置聊天 `webchat:dm:admin` 与 QQ 群/私聊合成同一条时间线（3.0 起）。不开启时行为与旧版逐字一致。

---

## 快速开始

1. 把本文件夹放到 `data/plugins/kira_session_merger/`
2. 装依赖：`pip install -r requirements.txt`
3. 重启 KiraAI 或重载插件
4. WebUI → **会话合并** → 打开**启用会话合并**
5. 其他保持默认即可。建议开启**合并组单一 Agent 队列**
6. 发 `/merge s` 看看是否生效

搞定。

---

## 它能做什么？（小白版）

| 功能 | 大白话解释 |
|------|-----------|
| **读时合并** | 不另存记忆。回答前把相关会话的内容拼一起看 |
| **同一人，不串台** | 知道别处发生过什么，但只在本窗口说话 |
| **组内排队** | 群A在跑时群B来消息先排队，等群A写完再处理群B |
| **跨窗口路由** | "去私聊/去XX群"→ 真切换过去接着干 |
| **硬重开 + 摘要** | 聊太久记忆太长？自动清理旧记录，清理前用 AI 压缩成一段摘要 |
| **软重启** | 只缩短"本次"看的范围，不动磁盘 |
| **偷看** | 偶尔瞄一眼其他会话没 @ 的消息 |
| **命令** | `/reboota` 清空所有会话记忆；`/resum` 压缩当前记忆 |
| **查历史** | 工具 `get_session_history`：取最近 N 条，或按时间 / 某人 / 关键词定位 |

---

## 核心玩法

### 读时合并 —— 怎么做到的？

```
回答前：
  群A记忆 ─┐
  群B记忆 ─┤─→ 按时间拼成一条线 ─→ 告诉AI"你现在在群A" ─→ 发给模型
  私聊C记忆 ┘
```

每条 user 消息前面会标注来源（如 `[群A]`），AI 回复不加前缀。

### 组内排队 —— 两个群同时 @ 怎么办？

> 注：排队的批次会在前一个批次落盘后以**新的 event_id** 重新派发；框架入站归档自带去重，但其它插件的 batch 钩子会再次收到该批次（计数/注入类插件会各多处理一次）。

```
群A在跑 → 群B消息来了 → 排队等待
群A写完落盘 → 等0.4秒 → 开始处理群B（上下文已包含群A刚写的）
```

不会同时开两个 agent，不会乱。

### 跨窗口路由 —— "去私聊继续说"

当你说"去私聊"或调用 `session_send`：
1. 投递通知到目标窗口
2. 目标窗口带着全部上文继续执行
3. 源窗口本轮结束
4. 短时间内重复路由会被拦截
5. 目标会话受适配器黑白名单约束（与官方 session_send 一致）：
   - `permission_mode=allow_list`：仅允许路由到 `user_list` / `group_list` 内的会话；
   - `permission_mode=deny_list`：禁止路由到列表内的会话；
   - 列表为空视为未配置，不拦截（老部署不受影响）。

---

## 推荐合并形态（四种玩法）

安装后在插件配置里调「合并范围」。会话 ID 格式：`qq:gm:群号` / `qq:dm:QQ号`。

### 1. 全部开启合并 —— 不再是分身，就是同一个人

| 配置项 | 建议 |
|--------|------|
| 启用会话合并 | 开 |
| 合并所有群聊 / 所有私聊 | 开 |
| 群聊与私聊互通 | 开 |
| 合并组单一 Agent 队列 | **开**（默认） |

> 最省心的方式。AI 在所有群和私聊里共享记忆，走到哪都是同一个"人"。

### 2. 合并所有群聊 + 私聊 —— 随时了解各个群

| 配置项 | 建议 |
|--------|------|
| 合并所有群聊 / 私聊 | 开 |
| 群聊与私聊互通 | 开 |
| 最大合并会话数 | `6`～`12` |
| 其他会话超时 | 约 `20` 分钟 |

> 群和私聊互相可见，用超时和会话数控制总量，适合群多但不常同时活跃的场景。

### 3. 合并所有私聊 + 特定群

| 配置项 | 建议 |
|--------|------|
| 合并所有群聊 | **关** |
| 合并所有私聊 | **开** |
| 群聊与私聊互通 | **开** |
| 额外会话 | 填重点群 `qq:gm:…` |

> 不想所有群都参与合并？关掉群聊，手动把重要的群加进「额外会话」。

### 4. 只合并特定几个会话

| 配置项 | 建议 |
|--------|------|
| 合并所有群聊 / 私聊 | **关** |
| 额外会话 | **只填**要合并的 sid |
| 排除会话 | 可选 |

> 最精细的控制：只合并你指定的几个会话，其他互不干扰。

> **提示：**「群聊与私聊互通」只决定已参与合并的群和私是否放同一时间线，**不会**单独把全部群/私勾上。合并范围 =「合并所有群/私」+「额外」−「排除」。

---

## 合并排序模式：time vs session_blocks —— 上下文怎么摆？选哪个更好？

两种模式**看到的内容完全一样**（都是全局按时间竞争，保留最近 N 轮，N=最大合并轮数，超限时=保留轮数），区别只在**怎么排列**。

| | **time（默认）** | **session_blocks** |
|---|---|---|
| 排列 | 所有会话按时间交错成一条线 | 按会话分块：他会话块在前、当前会话块在最后 |
| 读起来像 | 完整人生时间线，现场感强 | 分章节的日记：「群里三章 + 私聊十章」 |
| 前缀缓存 | 实测两者命中率接近，不构成选择依据 | 同左 |

**怎么选**：
- **默认 time**：bot 能强烈感到「我刚才就在那个群里出现过」，多会话接龙、角色扮演沉浸感最好，大多数时候直接用这个即可
- 喜欢「分账本」式清晰分区、或ta自己试出某种模式更顺 → session_blocks（跨会话记忆同样完整，靠 `[session: xxx]` 来源前缀 + 「当前会话约束」提示词告诉模型哪些是别个会话的事）
- 拿不准就根据具体的bot表现和命中缓存率，和发 `/mpreview` 看看两种排列的实际样子再决定。

---

## 软重启 vs 硬重开 —— 记忆太长怎么办？**我其实推荐硬重开**

| 模式 | 做了什么 | 风险 | 适用 |
|------|---------|------|------|
| **Soft（软重启）** | 只看最近几轮，磁盘不动 | 低 | 偶尔超限、不想动数据 |
| **Hard（硬重开）** | 删除旧记录，只留最近几轮 + 自动生成摘要 | 中 | 想自动管理、真正释放 token |

**硬重开前的自动摘要**（仅 hard 模式）：
- `off`：不摘要，直接删旧记录
- `sync`（推荐）：先压缩旧历史为摘要写入记忆，再清理（阻塞几秒，精度最高）
- `async`：先清理不阻塞，摘要在后台补写（第一轮看不到摘要）

---

## Hard 模式 vs CCS（上下文压缩）—— 怎么选？

如果你也装了 [CCS（Context Condensation）](https://github.com/OldTangyuan/KiraAI-ContextCondensation) 插件，可能会纠结：它俩都是管上下文的，用哪个？

### 实际上，本插件的hard模式压缩重开等于是基于[ADS（auto delete session）](https://github.com/znq19/KiraAI_auto_delete_session_plugin) 的合并会话专用版，而ADS本身新版就建立在对CCS的学习和借鉴上。


### 建议：用 Hard 模式，禁用 CCS 。CCS 并不能兼容合并会话后的处理


#### 为什么推荐使用 hard 模式？

1. **够用**：hard 的摘要能覆盖 99% 的场景——被清理的旧对话压缩成一段摘要，AI 通常能自然衔接
2. **省心省 token**：只在超限时和到达持续压缩阈值才触发清理、额外调用LLM，平时零额外开销
3. **一个插件管全部**：合并、路由、排队、清理、摘要——都在一个插件里完成
4. **后台替换无阻塞**：借鉴CCS的思路下，把CCS唯一可能堵塞的一次合并最终摘要生成时机，默认换成了可以先以之前压缩好的拼接摘要先放过来，等后台生成好了，再找一轮放回来。


> 本插件会自动检测 CCS 的存在：默认策略是 `disable_ccs`（自动禁用 CCS）。也可在兼容设置里改为 `ignore` 让两者共存（不推荐，容易冲突）。

---

## 感谢 CCS 与作者老汤圆

本插件的硬重开前自动摘要机制的完善，很大部分来自于 [**CCS（KiraAI Context Condensation）**](https://github.com/OldTangyuan/KiraAI-ContextCondensation) 插件。

老汤圆的 CCS 是 KiraAI 生态中**第一个**系统性地解决"长期对话上下文管理"问题的插件。它的分层压缩管道、KV-cache 友好设计、指纹匹配追踪、后台异步预压缩等机制，展示了极其优秀的工程思路——**把"N轮对话的记忆"从"丢掉"变成了"持续压缩保留"**，这个思路本身就是一个范式转变。

正是 CCS 才让 KiraAI 真正开始有了**永久维护同一个上下文的会话**的可能。

感谢老汤圆的开源精神、优秀的代码设计和为 KiraAI 生态所做的贡献。

🔗 CCS 项目地址：[https://github.com/OldTangyuan/KiraAI-ContextCondensation](https://github.com/OldTangyuan/KiraAI-ContextCondensation)

---

## 配置速查

### 合并范围
| 项目 | 默认 | 说明 |
|------|------|------|
| 启用会话合并 | 关 | 总开关 |
| 合并所有群聊 | 开 | 所有群参与合并 |
| 合并所有私聊 | 开 | 所有私聊参与合并 |
| 群聊与私聊互通 | 开 | 群和私聊放同一时间线 |
| 最大合并会话数 | 8 | 一次最多带几个会话的记忆 |
| 额外/排除会话 | 空 | 手动加/减特定会话 |

### 上下文与重启
| 项目 | 默认 | 说明 |
|------|------|------|
| 合并排序模式 | time | 时间交错（现场感强）/ session_blocks 分块排版；看到的内容相同，实测缓存命中率接近 |
| 最大合并轮数 | 10 | 全局保留最近 N 轮 |
| 合并token上限 | 30000 | 估算token上限 |
| 超限保留轮数 | 6 | 超限后保留最近N轮 |
| 重启模式 | soft | soft=只看不删 / hard=删旧+摘要 |
| 摘要模式 | sync | hard模式下：off/sync/async |

### Agent 队列
| 项目 | 默认 | 说明 |
|------|------|------|
| 合并组单一Agent队列 | 开 | 组内排队串行 |
| 组锁超时 | 180秒 | 锁超时自动释放（正常/交棒/批次阶段被停等路径都会更快释放，仅异常兜底时才等到这里）。**必须 > 预期最长一轮 agent 运行时间（含工具循环）**，否则 TTL 强放锁后重放批次会撞上仍在跑的一轮（并行轮，打破组内单窗口）；建议 ≥600。插件启动时若检测到 ttl ≤（LLM 超时 + 工具超时）会打 warning |
| 队列最大长度 | 32 | 排队上限 |

### 历史查询工具
| 项目 | 默认 | 说明 |
|------|------|------|
| 启用历史查询工具 | 开 | 关闭后 AI 无法查询平台历史消息 |
| WS 通道优先 | 开 | 复用适配器连接（ID 与转发/撤回一致）；关闭则仅用 HTTP |
| 自动关闭 history_plugin | 开 | KSM 已含该功能，避免工具重复 |
| 主人 ID | 空 | 主人可查所有私聊与受限群；留空则不限制 |
| 额外允许的用户 | 空 | 除主人外可查所有私聊的用户 |
| 限制查看的群 | 空 | 仅主人可查这些群 |
| 查询缓存秒数 | 30 | 同一会话短时间重复查询直接返回缓存 |
| 熔断失败阈值 | 2 | 连续失败多少次进入熔断 |
| 熔断冷却时间 | 60 秒 | 熔断后多久内直接拒绝 |

**定位查询相关（v2.8.0 新增，默认值下不改变旧行为）**

| 项目 | 默认 | 说明 |
|------|------|------|
| 启用定位查询 | 开 | 总开关；关闭后完全等同旧版（只按条数取最近） |
| 允许时间/用户/关键词过滤 | 各自开 | 可单独关掉某一类条件 |
| 默认扫描条数 | 300 | 不传 `scan_limit` 时往回扫多少条 |
| 扫描条数硬上限 | 0 | `0`=按实现自适应（NapCat 2000 / LLOneBot 1200 / SnowLuma 800） |
| 单次扫描时间上限 | 25 秒 | 框架工具超时默认 60 秒，这里留足余量 |
| 单页抓取条数 | 50 | 会被实现自身上限压低（LLOneBot ≤30） |
| 每回合扫描总量上限 | 3000 条 | 跨调用累加，防连续调用打爆服务器 |
| 每回合查询次数上限 | 3 | 同一会话最多 2 次 |
| 返回扫描元信息头 | 开 | 强烈建议保持开启（见下） |
| 翻页失败自动重试 | 开 | 锚点失效时从最新页重新定位一次 |

---

## 历史消息定位（v2.8.0）

`get_session_history` 新增 6 个可选参数：`since` / `until` / `user_id` /
`keyword` / `offset` / `scan_limit`。**不传任何定位参数时行为与旧版逐字节一致。**

```
用户：昨天 9 点 10 分群里谁说过话？
  → get_session_history(session_id="qq:gm:123", since="2026-09-14 09:10", until="2026-09-14 09:11")

【定位】session=gm:123 | 条件=时间[09-14 09:10:00 ~ 09-14 09:11:00] | 命中=4 | 扫描=812条/28页 | 覆盖=09-13 20:04:00 ~ 09-15 11:23:00 | 到最早=否 | 耗时=4.2s
涉及: 小明[群名片:张三](10001)、李四(10002)
---
小明(10001): 早 (msg_id:88101)
李四(10002): 今天那个部署的事谁跟一下 (msg_id:88112)
```

（实际输出每行末尾都带 `(msg_id:数字)`，「涉及」按消息条数降序排列。）

### 关键设计

**① 自动适配 OneBot 实现。** 首次调用探测 `get_version_info`，据此选择锚点参数与翻页方向：

| 实现 | 锚点参数 | 扫描上限 | 限制 |
|---|---|---|---|
| NapCat | `message_seq` | 2000 | — |
| LLOneBot | `message_seq` | 1200 | 单次请求 ≤30 条 |
| SnowLuma | `message_id`（常为负） | 800 | 服务端强制 300ms 间隔 |

**② 诚实报告。** 元信息头会说明实际扫了多少、覆盖多长时间、是否扫到头：

- `命中=50+` 的**加号表示下界**——扫描因命中够数/条数上限/时间上限提前停止了，真实命中可能更多；
  只有扫到会话最早或 `since` 边界时才给精确数字
- 未命中时明确说「扫描范围内未命中（已扫最近 N 条，未到会话最早）」，
  **不会**说成「群里没人说过」

**③ 多个条件是 AND。** `user_id=X` + `keyword=Y` 表示「X 说过的、含 Y 的消息」，
不是「X 说过的所有消息」。

**④ 消息作者带 QQ。** 显示为 `昵称(QQ)`，因为昵称和群名片都会变、且经常不一致。
「涉及」行按 QQ 聚合，名片与昵称不同时并列显示，超过 5 人只列最活跃的 5 位。

**⑤ 分层防循环**（避免多轮定位把服务器打爆）：

| 层 | 机制 |
|---|---|
| 签名缓存 | 完全相同的条件直接回缓存 |
| 子集拒绝 | 条件相同但扫描范围更小 → 结果必然是子集，直接拒 |
| 扫描预算 | 每回合跨调用累计条数上限（默认 3000） |
| 调用上限 | 同一会话 2 次 / 每回合共 3 次 |
| 熔断 | 连续失败达阈值后冷却期内直接拒绝 |

> ⚠️ 定位是**从最新消息向更早翻页**再本地过滤，**不是搜索索引**。
> OneBot 协议本身没有任何按时间/关键词检索的接口
> （NapCat 内部的 `queryMsgsWithFilterEx` 并未暴露成 onebot action）。
> 最近几百到几千条很快，很久以前的消息可能够不着。

---

## 命令

| 命令 | 作用 | 默认 |
|------|------|------|
| `/merge s` | 显示合并状态 | 关 |
| `/merge p` | 预览合并历史 | 关 |
| `/reboota` | 清空所有合并会话记忆 | 关 |
| `/resum` | 压缩当前会话记忆（摘要+硬重开） | 关 |

> `/reboota` 和 `/resum` 建议开启权限白名单。

---

## 兼容说明

- **KiraAI core** `>= 2.6.1`
- **Python** 依赖：`httpx>=0.27.0`（仅历史查询工具需要）
- **ADS 插件**：soft 模式共存；hard 模式自动禁用 ADS
- **CCS 插件**：默认自动禁用 CCS（可改为共存但不推荐）
- **chat / sustained-chat**：不修改其防抖逻辑
- **不修改 KiraAI 本体与其它插件源码**

---

## 常见问题

**Q：token 会不会暴涨？**
A：会比单会话高。用最大合并会话数、超时、轮数/token 上限控制。

**Q：两个群同时 @ 怎么办？**
A：排队串行。先到的先跑，后面的等前一个落盘后再跑。

**Q：路由后源会话没回复？**
A：正常。任务在目标会话继续，源会话可简短确认也可不发言，看 AI 心情。

**Q：怎么确认在生效？**
A：看日志里的 `[MERGER]` 前缀，或用 `/merge s` 命令。

**Q：hard 模式会丢数据吗？**
A：会删除旧记录。但摘要保留了关键信息。担心的话先用 soft 模式。

---

<details>
<summary><strong>更新日志 Changelog</strong></summary>

### 2.9.6

- **适配 KiraAI v3.5.5 `on.im_batch_received`**：新增特性探测的早期钩子（旧框架无该钩子时零注册）。组锁已被占用时，新批次在**会话轮次锁 / Prepare 之前**直接入队并 `stop()`（`GroupAgentQueue.enqueue_if_busy`，不占锁、不消费重放授权）；组空闲时仍由原 `on.im_batch_group_queue(LOW)` 的 `try_begin` 占锁，保持「只有批次仍会继续才占锁」的安全语义。排队批次不再先做图片压缩/格式化。
- 新增 `tests/test_early_enqueue.py` 覆盖早期入队/空闲不占锁/重放授权不拦截。
- 版本 2.9.5 → 2.9.6

### 2.9.5

- **🔴 组队列真正接线（此前是死代码）**：`_build_components` 从未实例化 `GroupAgentQueue`，`_wrap_update_memory` 也从未被调用 → `enable_group_agent_queue=true`（默认）的「合并组单窗口 / 组内排队」完全未生效。现已在 `initialize` 中实例化并按开关 wrap `update_memory`，落盘后释放组锁并自动重放排队批次。
- **🔴 硬重开延迟写不再丢新回合**：3.0 下 hard reset 入队时只记参数，`flush_deferred` 冲刷时重读最新记忆再应用「留 keep 轮 + 融合摘要」；超时僵尸线程的迟到写也不会用旧快照覆盖期间 append 的回合。
- **🔴 线程区不再改 `req`**：`_build_apply_result` 只读合并并返回数据，事件循环在 `await` 成功后才把结果写进 `req.messages` / 系统提示；`to_thread` 超时后线程继续跑也不会污染正在发送的请求。
- **🔴 摘要头部安全写回**：`_write_summary_head_safe` 改用 `sm_transform_chunks` 在框架 `_write_lock` 内完成「读→头部校验→写」（3.5.x），`_write_summary_to_memory` 的 `check_head=False` 改为校验头部（不再覆盖 ADS/其它写者刚写的新摘要）。
- **🔴 无摘要硬重开修复**：`_estimate_group_tokens` / `_should_compress_continuously` 统一复用 `count_messages_tokens`（dict 消息也计 reasoning_content / list-text / tool_calls JSON），预检与真实合并口径一致；sync 未生成出摘要的成员（immediate 超时 / append 未就绪）一律补写 async 摘要，不再静默丢历史；`_summarize_members` 超时改为收集已完成成员的部分结果。
- **🟠 3.5.x 适配**：`SessionMirror` 改为增量刷新（先拉元数据 `include_content=False` + 轻量计数，只对 updated_at/chunk 数变化的会话读 content，通常每轮 1 个）；过滤 `kind != "im"` 的会话（排除 `subagent:dm:*`），`GroupResolver` 同样拒绝 `subagent`  adapter；`_mirror_req_mismatch` 两侧都忽略 SUMMARY_MARKER（不再每次请求都判不一致强制刷新）。
- **🟠 同秒摘要头改写可见性**：KSM 镜像增量刷新原先只看 updated_at/chunk 数，同秒内仅替换摘要头（chunk 数不变）会被误判「没变化」保留旧摘要 → 合并视图同时出现旧摘要（镜像）与新摘要（ADS 请求级）两份。现 `_mirror_req_mismatch` 额外比对摘要头内容（镜像有摘要且与请求不一致即刷新单 sid），`_on_session_memory_written` 按 sid 失效镜像条目（pop + ts=0）。
- **🟠 数据保活收尾**：摘要 store `set()` 刷新插入顺序（同秒并列裁剪不会淘汰刚更新的条目）；`_update_store_after_reset` 只写入真正生成的摘要、不再对「本次未生成摘要的成员」pop 旧累计 store（此前 async/未就绪硬重开会提前清空 store，破坏 F1 的旧摘要保留）；`_summary_tasks` / `_background_merge_tasks` 的 finally 全部改为身份守卫（旧任务取消后不再误摘新任务）；摘要 store 超 500 条按更新时间裁剪。
- **🟠 谱系清理细节（三轮补充）**：`forget_session` 的 1024 上限清理按 `_group_id(sid)` 查重置锁（原来按 sid 查永远查不到）且只计入未完成任务。
- **🟠 第二轮全量审计补充**：① anchor 不再拼进宿主 `chat_env` Jinja 模板正文（标题/群名含 `{{ }}`/`{% %}` 会触发 StrictUndefined 或模板求值）——改为独立 `chat_env` 动态 Prompt（`render_template=False, persist=False`）+ 单次占位替换；② CCS / history_plugin / ADS 互斥检测补充扫描 `plugins` 目录 manifest（加载顺序无关：KSM 先加载也能提前禁用后加载的 CCS/history/ADS）；③ 组队列重放批次标 `_qm_self`（sustained-chat / default-chat(z) 的 QueueMerge 与 midflight 直接放行，不会把重放批次再扣进 pending）；`release_if_active` 支持 `written_at`（延迟的旧 update_memory 不误放新锁）与 `require_expired`（sweeper 不误放未过期新锁）；④ 组锁 TTL sweeper（5s 周期，过期锁自动释放并续跑队列）。
- **🟠 三轮审计补充**：① 修复既有 hard+async 摘要丢失：async hard 重开已剥头时写回期望头改为 `""`（原来拿重开前旧头当期望头必失败），且写回失败重对齐路径 `_resolve_base(preserve_store=True)` 不会因镜像刚 invalidate 读不到内容而 `pop` 掉累计 store；② `flush_deferred` 改为逐条出队，取消时未处理项保留可重放；③ `_reset_gen` 超 1024 条清理无在飞任务/未持锁旧条目；④ compat 目录扫描空 `plugin_dir` 不退化扫 CWD。
- **🟡 其他**：`_preheat_pending` 增加谱系号（重开/清空后旧预热结果被拒绝）；`session_send` 工具描述改为改工具实例属性（3.5.x `to_list()` 每次新建 dict，旧写法是空操作）；`on_step_result_continuous_compress` 先判 enabled 再刷新镜像；`run_all.sh` 不再用 `| tail -1` 吞退出码，失败会真实非零退出。
- **复审补充修复**：组队列增加 TTL sweeper（批次未走到 `update_memory` / 异常中断时过期锁自动释放并续跑队列，不再永久滞留），`update_memory` 失败也释放组锁；`_harvest_for_group_sync` 中 immediate 现场生成成功的成员从 `missing` 剔除（不再重复 async 补写/叠加摘要）；async 模式重开后收割预热摘要改用重开前谱系校验（预热结果不再被谱系递增误拒）；`SessionMirror.refresh_sids` 不再把整表时间戳置新（避免被 invalidate 的会话在 TTL 内出现镜像空洞）；修正 native media ref 日志参数顺序。
- **测试**：新增 `tests/test_audit_2_9_5.py`（49 项：组队列真加载/自动重放/sweeper/terminate 复原、原子硬重开、增量镜像、subagent 过滤、计数口径、头校验、谱系拒绝/expected_gen、immediate missing 去重、镜像对账、anchor 模板安全、compat 目录扫描、written_at/require_expired 防误放、hard+async 旧摘要保活、flush 取消安全）；3.5.2 全量 10 套件通过，2.34.8 9 套件通过（新套件 3.x 专属 SKIP）。

### 2.9.4

- **来源字段改为「齐全才算已有」**：群聊必须有 `group_name` / `group_id` / `user_nickname` / `user_id`，私聊必须有 `user_nickname` / `user_id`；只看到昵称不再当作完整头部（否则 S 定时任务首拉的历史会漏群名）。缺哪个补哪个：群名/群号从会话标题与 sid 补，私聊昵称/QQ 从标题与 sid 补。
- **偷看补齐发言人身份**：观察池新增 `sender_card`（3.3.0 的 `group_nickname`）；prefix 模式输出完整 `[group_name: G group_id: GID user_nickname: N, group_nickname: C, user_id: U]` + 时间，私聊输出 `user_nickname` + `user_id`。修掉「群名缺失时把发言人名字当群名」的误标。compact 改为 `[gm:GID|群名|昵称|QQ]`，旧 observe.json 无 `sender_card` 自动回落。名字/群名含 `[` / `]` 时方括号与 `|` 转全角，防止伪造消息头。
- **`message_types` 清洁**：组队列优先读 `supported_elements`，只有 2.x 没有该字段时才读 deprecated 的 `message_types`，不再每批触发弃用告警。
- notice 行（戳一戳/禁言等）只按 `group_id` / `user_id` 判定，不再重复套群名/昵称，避免通知变噪音。
- 新增 `tests/test_source_identity.py` 17 项；全量 316 项通过（29/15/32/110/70/26/10/7/17）。

### 2.9.3

- **摘要写回改为「等框架写锁 → 重读 → 头部校验 → 写回」**：修复后台摘要替换的旧快照覆盖问题。此前是「读 → 等锁 → 写旧快照」，框架在等待期间 append 的回合会被吞掉（实测 6 chunks → 5，`MEANWHILE` 丢失）；现在读发生在等锁之后，append 会被包含。
- **计数补齐**：`count_messages_tokens` 补 `reasoning_content`，多模态 list 只取 `text` 部分（不再 `str(list)`）。
- 新增独立回归 `tests/test_safe_summary_write.py`（安全写回 + 头部校验 + 计数）。
- 全量测试（新增 7/7）通过。

### 2.9.2

- **保留高优先级插件的请求级摘要（P0）**：`_apply_sync` 会 `clear()` 整个 `req.messages` 再从镜像重建；现在先把 marker 开头的摘要消息收集起来、重建后补回最前面。否则 ADS 的截断摘要桥会被直接丢掉（实测 `ADS-BRIDGE-SUMMARY` 消失）。
- **摘要消息不再加 `[session:]` 前缀**：`_format_source_prefix` 对 `[前情摘要|系统注入]` 开头的 user 消息返回空前缀。否则 reboot 等靠 marker 识别摘要头的插件认不出，最终请求会出现两份摘要（实测 2 份 → 修复后 1 份）。
- **rounds / keep 钳制修正**：`merge_trigger_rounds > 框架窗口` 按窗口钳制（不再永不触发）；`_clamp_keep` 改用真实窗口，避免重开后头部摘要被下一次 append 截掉。
- **后台写回加框架写锁等待**：`sm_write_chunks` / `sm_clear` 写前等 `SessionManager._write_lock` 释放，缩小 3.0 整段替换与 finalize 追加的读改写窗口。
- **镜像请求级新鲜度**：`on_llm_request` 在 TTL 刷新后用当前请求的 messages 与镜像对账，不一致就强制刷新。外部插件（ADS/reboot）刚改过记忆时，不会再在 1.5s TTL 内读到旧镜像。
- 全量测试（29/15/32/110/70/26/10）通过。

### 2.9.1

- **兼容 KiraAI 3.0 GA 弃用面**：批次事件构造 `message_types=` 改双世代字段探测（3.0=`supported_elements`，2.x=`message_types`）；`ctx.message_processor.send_message_chain` → `ctx.send_message_chain`（两代等价）
- **修复 3.0 上七个潜伏行为 bug**（2.x 下无症状，3.0 才会发作）：
  - `read_reset_parts` / `_session_has_messages` 直读 3.0 已移除的 `chat_memory` ⇒ 改走镜像层（修复前 3.0 上**摘要永远不生成**、截断保活判定失灵）
  - 手动压缩重开（`/reboota` 路径）线程区写入没传 defer 队列 ⇒ 3.0 上**手动重开/摘要写入被整笔跳过**
  - `apply_to_request` 的镜像刷新移到预检**之前**（顺序错会拿旧镜像判定，漏掉刚到的消息）
  - `_continuous_compress_run` 入口补镜像刷新（后台任务不再读空镜像）
  - 订阅 `session_memory_updated`（追加事件）让镜像随新消息失效（框架两代都发这个事件，之前只订了 written）
  - 6 处 `refresh_mirror(self.session_mgr)` 引用了**不存在的属性**（插件只有 `ctx.session_mgr`）——2.x 下刷新是 no-op 所以无症状，3.0 下被静默吞掉 ⇒ 镜像永不刷新
- 测试双世代化：3.0 用临时 sqlite 真库驱动 SessionManager；2.x 33/33、3.0 GA 32/32（T1 为 2.x 专属竞态，GA 明示跳过）
- 版本 2.9.0 → 2.9.1

### 2.9.0

- **3.0 rc.1 兼容：会话镜像双世代层（新增 `session_mirror.py`）**——rc.1 移除常驻 `chat_memory` 与全部同步记忆 API（`fetch_memory`/`read_memory`/`write_memory`/`get_session_info`/`get_memory_count`），旧实现直读内部 dict ⇒ **静默全损（合并永远为空）**。现为 3.0 提供 chat_memory 等价镜像（异步入口预热 + 同步读点只读缓存），`hard_reset`/`merge_engine`/`cross_session` 全链路双世代化；2.x 原路径零改动
- **清空会话改为只清对话内容**：不再 delete+重建（会连会话标题/能力设置一起抹掉），3.0 走 `update_session(sid, content=[])`
- **跨适配器合并（默认关）**：新增 `merge_across_adapters` 开关，`webchat` 适配器入局（rc.1 内置适配器，`webchat:dm:admin`），与 `allowed_adapters` 白名单联动实测有效
- 版本 2.8.5 → 2.9.0

### 2.8.5

- **🟢 观测性：跨会话路由到 QQ 官方会话时打被动窗口提示**
  - ROUTE 在目标会话执行时，若目标是 QQ 官方适配器（结构性识别 `_group_reply_ids`），
    打一条 INFO 提示：本轮由合成控制消息触发、没有新鲜 msg_id，被动回复窗口（5 分钟）
    可能已过期，发送若报 40034005「msg_id已过期」需 fullmsg-bridge（v1.2.0+）的
    主动消息兜底接管。纯日志改动，不改变任何合并/路由行为。

### 2.8.4

- **🔴 修复：预热→收割链在多种时序下全部失效（P0，预热白算）**
  - `_harvest_continuous_compression` 在预压缩任务完成后直接返回 None（任务完成会自摘注册表），
    有效 pending 被忽略；现改为任务已结束/已自摘时同样返回 pending，由调用方做谱系校验。
  - 收割验收与增量压缩从「严格指纹相等 / 按长度切增量」改为**内容锚点对齐**：
    覆盖谱系一致即可收割（锚点之后的新增部分单独补写；锚点丢失按保守全量处理）；
    框架原生窗口滑动不再导致每轮全量重压缩。
- **🔴 修复：degrade 路径 keep 分歧导致信息丢失（P0）**
  - 预检（生成摘要用的 keep）用时间窗、实际重开用「仍超预算」降级信号，
    降级轮次里实际丢弃范围大于摘要覆盖范围，多丢的轮次既未被保留也未被摘要。
    现统一：预检使用与重开一致的降级信号，并同样套 keep 钳制。
- **🟠 修复：累计摘要链断裂（P0）**
  - 成员头部摘要被框架原生截断后 `sync_with_head` 会清掉累计存储；
    现会话仍继续时保留，下次重开随合并结果写回（会话清空/删除才丢弃）。
- **🟠 修复：apply 超时后线程仍完成 hard reset（P1）**
  - `to_thread` 无法取消：超时仅"跳过本轮合并"，磁盘仍会被重置且累计存储未同步；
    现 hard reset 后的 store 同步在**线程内**完成，超时也不丢一致性。
- **🟡 keep 钳制无条件生效**（tokens 模式同样防止头部摘要在首次追加即被截断）。
- **🟡 预热门控**：预热仅在存在消费方（hard 自动重开 / 启用 `/resum`）时运行，避免默认配置下空转。
- **🟡 会话清空/删除的精确清理**：监听 `session_memory_written`（写空）/`session_deleted`，
  同步丢弃累计摘要与暂存；`/reboota` 一并复位引擎暂存；`terminate` 反订阅。
- **🟡 稳健性**：收割超时路径不再吞 `CancelledError`。
- **🔵 规范对齐**：schema 6 处已废弃的 `enum` 改为 `string` + `options`。
- **🔵 新增真框架集成测试** `tests/test_integration_framework.py`（需 KiraAI 源码，自动跳过）。
- **🔵 摘要预处理并发化**：超长工具结果/图片描述从串行改为有界并发（同进程全局上限 3），预热/async 补写更快就绪；单项失败仍回落原文、调用次数不变。

### 2.8.3

- **🔴 修复：组队列重放死锁（P0，排队消息滞留 180s 甚至被丢弃）**
  - **机制**：`pop_next_and_begin` 取出队首即占锁（`running=True, active_event_id=""`），
    drain 授权新 event 并发布后，重放批次走到 `try_begin` 授权分支发现
    「锁仍被占且未过期」→ 误判重新入队 + `stop()`；而重放监听器在「授权已消费」分支
    退出**不放锁** → 幻影锁挂到 TTL 180s，循环饿死，队列积满 32 后丢弃最旧消息。
  - **修复**：`try_begin` 授权分支区分「`pop_next_and_begin` 为本次重放预留的占位锁」
    （running 但 `active_event_id` 为空且 sid 匹配）与「别人真实占用的锁」——
    占位锁直接接管，真占用才重新入队。
  - **回归测试**：`tests/test_replay_stop_release.py` 新增 T8/T9——走**真实 `try_begin`**
    验证「A 运行 → B 入队 → A 释放 → drain 占位锁 → 授权重放 → try_begin=True」
    （修复前 FAIL，修复后 PASS；现有 T1 用 `consume_authorization` 绕过真实路径所以漏掉），
    以及「授权批次撞上别人真实占锁仍重新入队不丢消息」。

- **修复：观察池无视 discard（黑名单内容泄漏进合并上下文）**
  - S/Z 等前置插件（HIGH）对拉黑/抑制消息的 `event.discard()` 不会中断 handler 链，
    被拉黑用户的消息仍进观察池并可能被"偷看"注入合并组 LLM 上下文。
  - `on_im_message_observe` 增加 `process_strategy == "discard"` 检查，已丢弃消息直接跳过。

- **修复：`threading.Lock` 冻结事件循环（P1）**
  - 后台摘要写回 / `_write_summary_to_memory`（被 `apply_to_request` 在 ON_LLM_REQUEST
    关键路径调用）/ 手动压缩重开三处都在事件循环里对 `threading.Lock` 做阻塞获取，
    而持锁方可能在 `to_thread` 里做 N×全量落盘 → 整个事件循环冻结秒级。
  - 新增 `_async_reset_lock()` 异步上下文管理器：锁本体仍是 `threading.Lock`
    （不与 asyncio.Lock 混用），只把「获取」挪进 worker 线程；事件循环路径上的
    同步全量落盘（`write_memory` / 手动 `hard_reset_members`）一并包进 `to_thread`。
    `to_thread` 内（`_apply_sync`）的持锁段保持不变。

- **修复：预热任务超时丢引用（重复后台压缩叠加）**
  - `_harvest_continuous_compression` 的 `wait_for(shield(task))` 超时后从
    `_preheat_tasks` 摘除但任务仍在跑 → 下次调度再起一个 → 同 sid 叠加多个后台压缩。
  - 改为超时保留注册（任务完成回调里自检清理，仅当注册表仍指向本任务时才摘除）；
    选「保留」而非 `cancel()`：取消会浪费已经花掉的 LLM 摘要费用。

- **修复：跨会话 session_send 乒乓（A→B→A 每跳一轮 LLM 费用）**
  - 路由正文新增 `hop` 计数（旧格式按 1 兼容；`[merge_cross_session_request]`
    识别标记不变），hop ≥ 2 拒绝投递并记 warning；
  - 去重键由有向 `(source, target)` 改为无向 `frozenset({source, target})`（TTL 25s 不变）。

- **提速：历史工具 get_msg 批量刷新并行化**
  - `_MAX_REFRESH=10` 的刷新循环原先串行 `await`（单次超时 15s，最坏 ~150s），
    改 `asyncio.gather` 并行（保持结果按下标映射回原位置，顺序不变），单批次最坏 ≈15s。

- **提速：观察池节流落盘不再卡事件循环**
  - 观察池 flush 的同步 `write_text(json.dumps)` 挪到 worker 线程（写前快照，
    防与 add 并发）；`flush(force=True)` 语义不变。

- **治理：若干 per-group 字典无界增长**
  - 重放监听器 TTL 兜底退出时丢弃对应授权（`_authorized_event_ids`）；
  - 组锁释放后若队列空且未运行，删除该组状态（`_states`）；
  - `_reset_locks` 超 256 时淘汰未持有的锁；`_soft_state` 三张表超 512 时
    惰性淘汰 7 天未活跃的组。

- **文档/告警：组锁 TTL 必须 > 预期最长一轮 agent（含工具循环）**
  - README 明确建议 `group_agent_lock_ttl_sec` ≥ 600；插件 on_loaded 时若
    ttl ≤（LLM 超时 + 工具超时）打 warning（默认值 180 未改，保持向后兼容）。

### 2.8.2

- **热修：v2.8.1 引入的模块导入错误导致插件初始化失败**
  - **现象**：升级到 v2.8.1 后日志出现
    `ERROR [plugin_manager] Failed to initialize plugin kira_session_merger: No module named 'group_agent_queue'`，
    插件被禁用（聊天照常，只是不再跨会话合并）。
  - **根因**：v2.8.1 在 `_load_cfg` 里新增 `resolve_settle_sec()` 调用时写成了**绝对导入**
    （`from group_agent_queue import …`）。框架以「包」的形式加载插件
    （包名 `plugins.<目录名>`、主模块 `plugins.<目录名>.main`），**插件目录不在 `sys.path` 上**，
    插件内引用自家兄弟模块只能用**相对导入**（`from .group_agent_queue import …`）——
    本仓库其余 16 个模块一直如此，这次是唯一例外；由于它跑在 `initialize()` 的调用链里，
    模块导入阶段看不出来，一进初始化就炸。
  - **修复**：改为并入文件顶部的相对导入
    （`from .group_agent_queue import GroupAgentQueue, resolve_settle_sec`）。
  - **防复发**：`tests/test_consistency.py` 新增静态守卫
    「自家模块无绝对导入」——扫描全部 17 个模块，任何 `from <自家模块> import …` /
    `import <自家模块>` 都会被判 FAIL 并点名到行（已做反向验证：把绝对导入注回去立即报红）。
  - **验证**：新增 `repro` 式检查「框架式包加载（`plugins.<dir>.main`，插件目录不在
    sys.path）→ 导入主模块 → 执行 `_load_cfg()`」；修复前复现
    `ModuleNotFoundError: No module named 'group_agent_queue'`，修复后通过。
  - 说明：你的配置文件未被这次事故改动（初始化在写回之前就失败了），升级到 2.8.2 即可正常。

### 2.8.1

- **优化：组锁快速释放（补上"批次阶段被 stop"这条缝）**
  - **背景**：组锁在 `pop_next_and_begin`（重放取队首）时占用，正常路径由
    `update_memory` 落盘后释放；v2.1.0 的「组锁补充释放」覆盖了 **LLM 请求阶段**被 stop
    与走到 `update_memory` 的路径。但**重放批次可能在到达本插件之前就被别的插件 stop**
    （聊天插件的队列合并 / 随时插话类插件在更高优先级拦截）：此时本插件的
    `on_im_batch_group_queue`（LOW，最后执行）根本没跑到 → 授权未被消费，本轮也永远不会
    execute → `update_memory` 不会发生 ⇒ **组锁只能等 TTL（默认 180s）**，
    同组合并组里其它会话的批次白白排队（消息不丢，只是延迟）。
  - **修复**：批次发布后挂一个轻量监听器（`group_agent_queue.schedule_replay_watch`）：
    - 授权被消费（= 本插件 `try_begin` 已接手）→ **立即退出**，一切交回既有路径（零影响）；
    - 观察到**我们发布的那个 event 被 `stop()` 且授权未消费** → 提前释放组锁并调度下一批
      （框架的批次钩子循环此时已 `return`，该批次不会再有 LLM/记忆写入，释放是安全的）；
    - 释放前双重校验「锁仍属于本次 sid」+「锁的获取时间不晚于本次发布」，防 TTL 过期后
      锁已被更晚的批次接手时误放；
    - 未停也未消费（例如总线繁忙仍在排队）→ 不动作，到 TTL 交回原兜底。
  - **影响面**：纯新增监听，不修改任何既有分支 —— 正常流程、忙碌入队、交棒、崩溃兜底
    行为**逐字节不变**；监听器自身的异常/取消一律静默，卸载随 `clear_all` 取消。
  - **实测**（`tests/test_replay_stop_release.py`，14 项断言）：批次阶段被 stop → 组锁
    **约 50ms** 释放（修复前只能等 180s TTL；监听器首检 50ms、随后退避到 2s，
    正常批次都在第一次醒来就发现"授权已消费"并退出，成本≈每次重放多醒一次）；
    授权已消费 / 未停 / 锁属他人 / 锁更新 四种情况均**不误放**。

- **提速：`group_agent_settle_sec` 默认 0.4s → 0（落盘后立即调度下一批）**
  - **为什么安全**：组锁是在 `update_memory` **同步落盘之后**才释放的（框架
    `session_manager.update_memory` 内部先写入内存再 `_save_memory` 同步写盘，返回时已落盘），
    所以"落盘后立刻调度"不会让下一轮读到未落盘的历史；0.4s 只是旧默认留下的缓冲。
  - **旧值迁移**：升级时，配置里恰好是旧默认 `0.4` 的会被**自动迁移为 0**（并写回配置文件，
    避免 WebUI 显示 0.4、实际按 0 跑的错位）；**用户自己改成过别的值（如 1.5 / 0）原样尊重**。
  - **保留旋钮**：如果更看重"同会话连发尽量并进同一窗口"的观感，可以在 WebUI 把它改回
    0.2~0.5（本项只是把默认值改成"最快"，随时可调回）。
  - **验证**：纯逻辑用例 `tests/test_replay_stop_release.py` S1–S7（未配置→0 / 旧默认→迁移 /
    显式值保留 / 非法值安全）；端到端迁移（真实 main.py + 真实 config 路径）另行实测：
    0.4 → 写回 0、1.5 → 保持不动、缺键/非法值不炸不动。

### 2.8.0

- **新增：历史定位查询**——`get_session_history` 支持 `since` / `until` / `user_id` /
  `keyword` / `offset` / `scan_limit`，可按时间段、某人、关键词查找历史，
  不再只能「从最近往上数 N 条」。不传任何定位参数时行为与旧版**逐字节一致**。
- **新增：跨 OneBot 实现自适应**（`onebot_compat.py`）——首次调用探测 `get_version_info`，
  自动选择锚点参数与翻页方向：NapCat / LLOneBot 用 `message_seq`，SnowLuma 用
  `message_id`（signed int32，**常为负**）；扫描上限按实现自适应（2000 / 1200 / 800），
  **在钳制 scan_limit 之前完成探测**，避免首次调用被压到保守上限。
- **新增：翻页防呆**——识别「服务端不再返回更早消息」并停止，且**不会谎报**「已到会话最早」。
- **新增：扫描元信息头**——每次定位返回「命中 / 扫描条数 / 覆盖时间 / 到最早 / 耗时」，
  未命中时明确说明「扫描范围内未命中」并给出加大 `scan_limit` 的建议，
  避免模型把「没扫到」说成「群里没人说过」。
- **新增：三层防循环**（替代原先的「同目标每回合 1 次」）——
  ① 查询签名缓存（相同条件直接回缓存）；
  ② 子集拒绝（条件相同但扫描范围更小 → 结果必然是子集，直接拒）；
  ③ 扫描量预算（每回合跨调用累计条数上限，防止一轮内扫几十万条）。
  调用上限随之从 1/2 放宽到 **2/3**，否则 `offset` 翻页无法进行。
- **修复**：定位结果现在复用与「最近消息」路径相同的占位消息过滤，
  SnowLuma 的合成占位行不会经关键词过滤露出（关键词 `引用` 不再命中占位行）。
- **修复**：定位配置项 `max_calls_per_turn` / `max_calls_per_target_per_turn` 真正生效
  （此前只读类常量，改配置无反应）。
- **消息显示带 QQ 号**：发送者由 `昵称` 改为 **`昵称(QQ)`**。昵称与群名片都会变、
  而且经常不一致，没有稳定 ID 时模型无法判断两个名字是否同一个人。
  最近消息与定位两条路径**统一**使用该格式。
- **「涉及」行按人聚合**：原先按「名字」去重，导致**一个人被算成两个**
  （昵称一个、群名片一个），人数虚高。现改为按 QQ 聚合，
  名片与昵称不同时并列显示：`小明[群名片:张三](10001)、张三[群名片:李四](10002)`；
  超过 5 人只列最活跃的 5 位并注明总人数（按消息条数排序）。
- **修复：多个定位条件现在是真正的 AND**。此前 `user_id` 命中会直接 `return True`，
  导致「某人说过的、包含某关键词的消息」退化成「某人说过的所有消息」，
  而报头仍声称两个条件都已生效。
- **修复：熔断从未真正生效**（KSM 原有缺陷）。`_note_failure` 里
  `if now >= self._circuit_open_until: self._fail_streak = 0` —— 窗口未打开时
  `_circuit_open_until == 0`，`now >= 0` 恒为真，于是每次调用都把计数清零，
  `_fail_streak` 永远停在 1，达不到阈值。改为只在窗口**真的开过又结束**时重置。
- **修复：`since` 扫到时间边界时不再显示「已到会话最早」**，该文案与上方的
  `到最早=否` 字段自相矛盾。
- **修复：带 `offset` 时不再把当前页说成「最新的 N 条」**（那是命中列表的中段），
  改为明确「此处列出第 X-Y 条」。
- **修复：报头的 `返回=N` 与实际渲染条数一致**（此前按截断前的列表计算）。
- **移除无效配置项 `keyword_scan_text_only`**：该选项名为「关闭后搜得更宽」，
  实际两条分支代码完全相同，**改了没有任何效果**。关键词匹配始终只搜正文可见文本
  （媒体 URL 永不参与匹配），语义现在与文档一致。

> ⚠️ 定位是**从最新消息向更早翻页**再本地过滤，不是搜索索引：最近几百到几千条很快，
> 很久以前的消息可能够不着。OneBot 协议本身**没有**按时间/关键词检索的接口，
> 本功能是对 `get_*_msg_history` 分页扫描的封装。

### 2.7.0

- **适配 KiraAI v2.34.2**：框架移除了 `SessionManager.max_memory_length` 实例属性（改为按
  `memory_overflow_discard_count` 成批丢弃）。本插件 `_rounds_limit()` 原先读该属性，
  属性消失后会**静默回落到硬编码 10** —— `rounds` / `either` 模式下若把轮数填 `0`
  （对齐框架窗口），「成员会话轮数是否达到框架窗口」的判断会从真实窗口（例如 50）变成 10，
  **合并触发明显提前**。现在新增 `_host_window()`：**老属性 → `kira_config` 配置 →
  框架 `_get_memory_limits()`**，逐级兜底，新旧框架都对。
- **顺带确认**：本插件 wrap 的 `session_mgr.update_memory` 在 v2.34.2 里**签名未变**，
  落盘后释放组锁的逻辑依然有效；`write_memory` / `fetch_memory` 也不受影响。

### 2.6.9

- **修复**：SnowLuma 合成占位行的另一种形态——`buildBackfillEvent` 的 `user_id` 是
  **被引用消息的发送者 uin（真实非 0）**，只有 `sender.nickname`/`card` 为空。2.6.8
  只按 `user_id==0` 判定，所以这类占位仍会以 `: [引用消息] (msg_id:...)` 漏到历史末尾。
- **修复**：占位判定改为「内容命中占位 token」+「发送者身份为空（`user_id` 为 0/缺失
  **或** `nickname` 与 `card` 同时为空）」；真实用户消息一律保留。
- **测试**：`tests/test_history_filter.py` 扩到 15 项。

### 2.6.8

- **修复（2.6.7 引入的回归）**：`"[转发消息]"` / `"[引用]"` 是**真实段的渲染结果**
  （转发卡片 / 无 id 的引用），不是占位。2.6.7 把它们放进占位集合、又加了"按段渲染
  二次判定"，导致**转发消息整条被过滤**、msg_id 丢失，bot 无法再转发嵌套转发。
- **修复**：占位集合只保留 `{"[引用消息]", "[空消息]"}`，且只对 **`user_id=0` 的合成
  占位行**生效；真实用户消息一律保留（即使正文恰好是 `[引用消息]`）。
- **增强**：转发段在 raw_message 缺失时渲染为 `[转发消息](id=<resId>)`。
- **测试**：`tests/test_history_filter.py` 扩到 13 项。

### 2.6.7

- **修复（根因实锤）**：内置历史工具的占位过滤漏判 CQ 转义。SnowLuma 的 `raw_message`
  是 CQ 编码串，占位文案 `[引用消息]` 实际以 `&#91;引用消息&#93;` 到达（`helper/cq.ts`
  的 `cqEscape`），旧判定只比未转义串 → 漏判 → 打印成 `: [引用消息] (msg_id:...)`，
  并把真实消息挤出窗口。对齐 history_plugin v1.3.3：`cq_unescape()` 归一化 + 双通道
  判定（raw / 段渲染 / `user_id=0` 合成事件）+ 显示反转义 + `get_msg` 刷新结果不再被丢弃
  + 过取（`min(80, count×3)`）后再过滤。
- **新增**：`tests/test_history_filter.py`（8 项断言，含 2026-09-08 日志同形回归）。

### 2.6.6

- **修复 native 多模态模式下因图片文件被清理导致的永久卡死（高风险）**：
  KiraAI native 模式下，用户发的图片被框架落盘为 `kira_image_ref`（文件引用）。
  当框架的媒体文件清理机制（`atm CLEANUP` / `cleanup_session_media`）删除旧图片后，
  合并视图中的老 ref 指向已不存在的文件。这些 ref 进入 provider 侧的
  `resolve_media_references` 时会抛 `ValueError`，而 `agent_executor.run()`
  只捕获 `APIStatusError` / `APITimeoutError` / `APIConnectionError` /
  `ProviderAPIError` 四种异常，`ValueError` 直接穿透导致协程崩溃。
  崩溃后 `update_memory` 永不调用，KSM `group_agent_queue` 的锁释放钩子
  （`_wrap_update_memory`）无法触发，组锁永久泄漏（TTL 180s 在无新消息时也不会过期），
  整个 merge group 从用户视角看就是「发图后 LLM 永远不回回复」。
  **修复**：`_apply_sync` 合并视图写进请求前，预检每条 `kira_image_ref`
  的文件存在性。不存在的 ref 替换为 `[Image removed: original cleaned up]`
  纯文字，不让异常进 provider 层。调试日志 `[MERGER] native media refs: total=%d stale=%d`
  可观察命中次数。
- **修复 timeline 对 native 多模态 list content 缺少来源前缀（低风险）**：
  `to_openai_messages` 中当消息 `content` 为 `list`（含 `kira_image_ref` 的多模态消息）
  时 `isinstance(content, str)` 为 False，source_tag prefix 不拼接。
  现在对 list content 的第一个 text 段也正确拼接 `[session: ...]` 前缀。
- **preprocessor 摘要输入增加图片数量标记（低风险）**：
  `_msg_text` 在消息含 `kira_image_ref` 时追加 `\n[图片: N 张附件]`，
  使摘要模型知道被丢弃历史中有图片（native 模式下 text 段仅为 `[Image attached]`）。

### 2.6.5

- **修复 WS 通道失效 bug（ctx 未注入）**：v2.6.4 的 `HistoryToolService._get_client` 访问 `self.ctx.adapter_mgr`，但实例化时从未传入 `ctx` → 每次取 WS client 都抛 `'HistoryToolService' object has no attribute 'ctx'`（被 except 吞掉）→ WS 通道从未生效，历史一直走 HTTP 兜底。修复：构造新增 `ctx` 参数，`main.py` 实例化时传入 `ctx=self.ctx`；WS 通道现真正生效（复用适配器连接，与转发/撤回同一 ID 命名空间）
- `ctx=None` 时优雅降级 HTTP（不崩溃）

### 2.6.4

- **内置历史工具升级对齐新版 history_plugin v1.3.2**：
  - **WS 通道优先**：复用适配器连接拉取历史（与转发/撤回同一 ID 命名空间，SnowLuma 下 get_msg 可反查），HTTP 通道兜底；新增 `use_ws` 开关（默认开）
  - **强解析**：raw_message 为占位（如 SnowLuma 的 `[引用消息]`）时改用 message 段数组；reply 段显示 `[引用 msg_id:xxx]`（原为 `[回复]`）
  - **get_msg 批量刷新**：媒体源缺失的消息自动调 get_msg 刷新（最多 10 条/次，SnowLuma 会刷新图片 URL）
  - **空引用占位过滤**：渲染后判定（内容为空 / 纯占位文本）的消息一律过滤，不再污染 LLM 上下文
  - 保留 KSM 特有：全局熔断、同回合调用限制、缓存、权限控制、结果截断

### 2.6.3

- **跨会话路由对齐官方 session_send 黑白名单检查**：KSM 接管 `session_send` 后原版的适配器权限检查（`permission_mode=allow_list` / `deny_list` + `user_list` / `group_list`）被绕过，本版在 `route_cross_session_request` 的目标校正后补回同等检查；空列表视为未配置放行，避免默认配置（allow_list + 空列表）下全部跨会话被拒、破坏老部署

### 2.6.2

- **适配新版工具注册机制，修复跨会话路由失效**：KiraAI 更新后工具改由 `ctx.tool_mgr`（`tool_set`）统一管理，`ctx.llm_api.tools_functions` 不再可靠，导致插件包装 `session_send` 时取不到工具函数，日志持续报 `cannot wrap session_send: llm_api missing`，跨会话路由直接失效。已将 5 处 `ctx.llm_api` 全部改为 `ctx.tool_mgr`（工具从 `tool_set` 取 `_func` 包装），路由恢复正常

### 2.6.1

- **修复跨会话路由 `Failed to get adapter` 报错**：适配器实例名不是 `qq` 时（如 `55`），LLM 照工具描述里的 `qq:` 示例拼接 target，路由直接抛异常。新增 `resolve_target_sid` 确定性校正：会话列表按 `*:type:id` 反查唯一命中 → 用真实 sid；启用中的 adapter 仅 1 个 → 直接替换前缀；有歧义才拒绝并返回候选 adapter 列表引导 LLM 重试
- **提示词去硬编码 `qq` 前缀**：session_send 重写 description 与 tip 示例按本机启用的 adapter 动态生成，并强调「从会话列表原样复制完整 target，勿自行拼接前缀」；`get_session_history` 的 session_id 说明同步改为通用 `adapter:gm:群号 / adapter:dm:对方号`
- **「允许的适配器」默认改为留空（不限制）**：不再默认预填 `qq`；hint 说明填的是适配器实例名（会话 sid 第一段，如 `55:gm:123` 中的 `55`，可在 WebUI 适配器配置里查看）。已有配置的用户不受影响（保留原值）

### 2.6.0

- **session_blocks 语义重设计：全局选择 + 分块排版**。选择与 time 完全一致——所有成员按时间全局竞争、保留最近 N 轮（N=`max_merged_chunks`，超限时=`keep`），当前会话无特权、活跃会话自然占大头；排版保持分块——他人块 sid 字典序在前、当前会话块恒在最后。两种模式看到的内容相同，只是排列不同
- **默认排序模式改为 time**（实测两种模式缓存命中率接近，时序现场感更适合多数场景）
- 取代 2.5.2 的「每块独立预算」方案：全局预算下块占几轮由时间竞争决定，可能为 0（与 time 相同）
- `preview` 预览同步为新语义

### 2.5.2

- **修复 session_blocks 模式合并失效**：其他会话块排在前、当前会话块在后，但三处截断（`trim_chunks` / 未超限 `apply_round_cap` / 超限 keep 截断）都是全局尾部保留——当前会话轮数达到上限时，其他会话块被整体丢光，合并名存实亡（默认配置即中招）。改为**按会话块各自截断再拼接**（未超限按 `max_merged_chunks`/块、超限按 `keep`/块），块顺序与前缀缓存设计不变；time 模式行为不变
- `preview` 命令改走与实际合并完全相同的构建路径，预览即所见

### 2.5.1

- **兼容框架动态提示词重定位**：适配 KiraAI 新版 `dynamic_prompt_position` 机制（框架默认自行把 sessions/chat_env/time 挪到当前 user 消息并外包 `<system_reminder>`）。新框架默认配置下 KSM 自动让位；旧框架或该开关关闭时，KSM 复刻框架同款方式兑底挪动 time（原对象 + `persist=False` + reminder 包裹）
- **修复时间格式化 bug**：原先挪动 time 时新建 Prompt 丢失 kwargs，模型实际看到的是字面量 `{time_str}`；现在移动原 Prompt 对象，时间正常格式化
- `move_time_to_tail` 语义升级为「保证 time 以框架同款方式离开 system prompt」，默认开启不变；与 ADS 同装时幂等（先跑者生效）
- 会话锚点（window anchor）随框架重定位进入 `<system_reminder>`，不再占用 system prompt，前缀缓存更稳定

### 2.5.0

- **时间队尾化修复前缀缓存**：将 `time` 段从 system prompt 末尾移到当前 user 消息前，使 system+记忆成为稳定前缀，跨分钟保持 KV-cache 命中
- **双触发+预算驱动降级**：支持 tokens / rounds / either 三种超限触发模式；上次重开后仍超预算时 keep 自动减半收敛（6→3→1）
- **累积摘要**：借鉴 CCS 设计，旧摘要 + 新增量合并，不再层层有损叠加
- **硬重开写穿**：直接覆写各会话记忆并保留标题/描述，不 delete_session
- **与 CCS 互斥**：自动检测并禁用 CCS，防止 CCS 将合并视图写入磁盘导致跨会话污染
- **合并排序模式**：`session_blocks`（按会话分块，当前会话恒在最后）vs `time`（时间交错），提高前缀缓存命中
- **持续后台压缩** v3：`append_then_merge` / `immediate` / `append_only` 三种策略
- **摘要输入预处理**：超长工具结果/图片描述先压缩再喂摘要模型

### 2.3.2

- **硬重开前自动摘要**：hard 超限重开前，用 LLM 生成被删历史摘要并写入各成员会话记忆首条（`[前情摘要|系统注入]`），重开后 bot 仍能衔接上文
- **sync / async 两种模式**：sync 阻塞生成后写入（精度最高）；async 先重开、后台补写（不阻塞）
- **连续降级摘要复用**：窗口内连续超限时自动读取上次已写入的摘要，避免重复调 LLM
- **只读预检机制**：`precheck_hard_reset()` 在真正重开前只读预判本轮是否需要 hard，避免摘要数据被重开先污染
- **压缩重开命令 `/resum`** 集成摘要：命令触发的硬重开同样受摘要模式控制
- **配置分组**：新增「硬重开前自动摘要」配置区（摘要模式、模型、超时、输入/输出上限、自定义提示词、详细日志开关）
- **摘要详细日志**：`enable_summary_logging` 开关，输出触发条件、复用判断、完整摘要文本等调试信息
- `summarizer.py` 模块：与 ADS 插件的摘要模块保持同构（独立副本，避免跨插件依赖）
- `reset_policy.py` 新增 `peek_should_check` / `peek_reset_keep` 只读方法，供摘要预检使用，不污染组级重开状态
- `hard_reset.py`：`hard_reset_session` / `hard_reset_members` 支持 `summary_chunk` 参数；新增 `compute_dropped_flat` 只读计算待丢弃消息（供 async 模式提前捕获）
- `merge_engine.py` 重构：摘要生成走独立 `_summarize_members` + `_schedule_async_summaries` + `cancel_summary_tasks`

### 2.1.0

- **合并组单一 Agent 队列**：同组合并组串行执行；busy 入队，等 `update_memory` 落盘后再调度；可配锁超时 / settle / 队列长度（*注：settle 的默认值在 v2.8.1 由 0.4s 改为 0s = 立即调度，旧默认会自动迁移；旋钮保留*）
- **组锁补充释放**：batch 在进 agent 前被 stop、或 LLM 阶段 stop 时尽快放锁，避免干等 TTL（*注：v2.8.1 补上了当时未覆盖的第三种情形 —— 批次在到达本插件之前就被其它插件 stop*）
- **时间线按轮原子排序**：跨会话交错时不拆开同一会话的工具链
- **assistant 不加来源前缀**；user / 偷看来源格式对齐
- **偷看前缀**与时间线一致，并保留 peek 标记
- **全部重启命令** `/reboota`（白名单与自定义文案，参考 reboot_plugin）
- **合并构建超时**可配置（默认 5s；hard ≥ 8s）
- 配置分组：合并范围 / 上下文 / **Agent 队列** / 锚点 / 历史 / 命令 / 调试 / 兼容
- 跨会话去重冷却移至「合并范围」；状态命令默认关闭
- 移除无效配置 `prefer_official_content`

### 2.0.0

- 读时合并 v2、合并范围、观察池偷看、软/硬重启
- 跨会话 ROUTE、交棒、历史工具、ADS 共存
- 范围解析与「会话」用语统一

</details>

---

## 常见问题（历史定位）

**Q：定位查询会查多久？**
A：命中够数即停（通常几十条）；带 `since` 时会一直扫到该时间点为止。
单次调用有 25 秒上限（`scan_max_seconds`），到点带着已扫结果返回并说明。

**Q：为什么「命中=50+」有个加号？**
A：加号是**下界**。扫描提前停止时（命中够数 / 条数或时间上限），
真实命中数可能更多；扫到会话最早或 `since` 边界时才是精确值。

**Q：返回的「涉及」行为什么一个人有两个名字？**
A：群里同一个人既有 QQ 昵称也有群名片，两者经常不同。按 QQ 聚合并列显示为
`小明[群名片:张三](10001)` —— 这样搜「张三」命中两个不同的人时也能分清。

**Q：为什么 `get_session_history` 说「扫描范围内未命中」而不是「没人说过」？**
A：因为定位是从最新往回翻页，扫到上限就停了，更早的消息根本没看到。
工具只能保证「在扫描范围内没有」，不能断言整个会话没有。

---

## License

AGPL v3.0 · 作者 **znq19**

欢迎 Issue / PR 反馈合并策略与跨会话体验。
