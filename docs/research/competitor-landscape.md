# Telecue 竞品与现成方案一手调研报告

> **调研日期**：2026-12-08  
> **调研对象**：围绕 **Telecue** 目标形态（Android 优先、随时待命的移动外脑 / 创始人 Seller 副驾驶：现场拾音并区分 **Owner** 与 **Interlocutor**、1–3 秒可一瞥的实时救场 **Cue**、流畅且不刷屏的实时 UI、日终 **Daily Review**、可接入自定义 Agent / 个人知识库）梳理开源项目、商业实时副驾驶与海内外 AI 录音硬件生态。  
> **信源原则**：仅采信官方网站、官方开发者文档、GitHub 仓库及厂商官方公告等一手来源；文中每项关键事实均附对应出处链接。

---

## 一、核心结论（Executive Summary）

1. **市场存在明显的「结构性空白」**：
   - **桌面视频会议实时提词**已经很卷（Cluely、Trellus、Winn.ai、Final Round AI、开源 Glass），但它们几乎全部绑定桌面端（Zoom/Meet/Teams 或浏览器拨号器），**不服务 Android 手机端线下当面沟通**。
   - **随身 AI 录音硬件/录音豆**已经进入巨头收编与大厂混战期（Plaud、被 Meta 收购并停售硬件的 Limitless、被 Amazon 收购并推出 Frontier/Eclipse 的 Bee、出门问问 TicNote、钉钉 A1、安克×飞书 AI 录音豆），但它们的核心仍是**录音沉淀 + 会后纪要/待办**，**几乎没有产品为创始人提供 1–3 秒低延迟、抗刷屏的现场销售救场 Cue UI**。
2. **如果明天不想从零造轮子，最接近的 3 条现成路径各有硬伤**：
   - **Hedy AI** 是目前唯一成熟做到「Android 原生 + 线下当面模式 + 实时对话建议 + API/Webhook/MCP」的商业产品，但它是闭源 SaaS，**无法用你自己的 Agent 接管实时 Cue 生成**，也缺乏 **Owner** 声纹分离、**Seller Profile** 知识边界过滤与销售复盘型 **Daily Review**。
   - **Omi（BasedHardware/omi）** 是架构最贴近 Telecue 后端诉求的 MIT 开源底座（支持无硬件 Phone-Only Android 模式、Speech Profile 声纹识别、Real-Time Transcript Webhook、Day Summary Webhook、Proactive Notifications），但其**致命短板在实时前端**：没有流畅的 live Cue 舞台界面，且主动通知 API 存在 **30 秒/次硬限流**，无法胜任 1–3 秒实时救场。
   - **TicNote / 钉钉 A1 / 飞书录音豆（+ Get笔记 MCP）** 拥有极佳的中文语音识别与个人/企业知识库生态，但前端形态锁定在「实时转写/摘要」或「企业关键词预警」，无法承载高密度的创始人临场救场体验。
3. **对 Telecue 的架构启示**：
   - **不必重造全栈，但必须自己掌握「移动端实时 Cue 交互层 + 低延迟触发门控（快通道）+ 销售语义 Daily Review（慢通道）」**。Omi 的开源音频/声纹思路、Hedy 的无 Bot 本地拾音体验、Trellus/Cluely 的单槽位防刷屏冷却机制、Plaud 的「会后深度精算」快慢分离哲学，正好拼出 Telecue 的最佳实践蓝图。

---

## 二、全景对比矩阵

| 产品 / 项目 | 类别 | 开源 / 自托管 | Android 线下当面 | 1–3s 实时救场 Cue UI | 声纹区分 Owner / Interlocutor | 日终 Daily Review | 自定义 Agent / API / MCP | 核心定位与短板 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Omi** (`BasedHardware/omi`) | 开源底座 | 是（MIT，可自托管后端） | 支持（Phone-Only 模式） | **弱**（仅系统推送，且 30s 硬限流） | 支持（Speech Profile） | 支持（Day Summary Webhook） | **极强**（实时转写/音频流 Webhook + Notification API） | 后端与开放性最契合，但无专属实时救场 UI 且推送延迟/限流卡死现场体验 |
| **Glass** (`pickle-com/glass`) | 开源副驾驶 | 是 | **不支持**（仅桌面端） | 支持（桌面浮窗） | 仅依赖系统音频/麦克风通道分离 | 弱（单次会议总结） | 可二次开发接入自定义模型 | 桌面屏幕+音频实时浮窗标杆，无 Android 端 |
| **Anarlog (原 Hyprnote)** (`fastrepl/anarlog`) | 开源笔记 | 是（Tauri/Rust 本地优先） | **不支持**（仅桌面端） | **不支持**（纯会后增强笔记） | 依赖本地转写配置 | 弱（会议笔记） | 可本地接模型 | 开源版 Granola，不做实时提词 |
| **Meetily** (`Zackriya-Solutions/meetily`) | 开源会议助理 | 是（本地 Whisper/Parakeet） | **不支持**（仅桌面端） | **不支持**（实时转写+会后总结） | 基础分段 | 不支持 | 本地 LLM 可配 | 面向隐私本地化会议纪要，非移动销售提词 |
| **stealth-voice-copilot** | 开源 Android 提词 | 是 | **支持**（原生 Android） | **支持**（AMOLED 暗黑提词卡） | 不支持声纹注册 | 不支持 | 有限（Gemini/Groq/端侧 LLM + PDF） | 最轻量的 Android 实时提词参考实现，但仅限面试 Q&A，无 Seller Profile/复盘 |
| **Hedy AI** | 商业移动教练 | 否（闭源 SaaS） | **支持**（Android/iOS/Watch） | **支持**（实时话术/追问建议） | 通用说话人区分，非 Owner 声纹边界 | 跨会议主题汇总（非销售承诺复盘） | **强**（REST API + 出站 Webhook + MCP） | 现成最接近 Telecue 的 App，但外部 Agent 无法反控实时 Cue 渲染 |
| **Cluely** | 商业实时副驾驶 | 否 | 弱（主力为桌面端浮窗） | **强**（隐蔽桌面覆盖层+即时纠偏） | 基于线上通话音频轨 | 单次通话评分卡 | 闭源 | 桌面视频通话救场标杆，非线下移动端随身外脑 |
| **Granola** | 商业 AI 笔记 | 否 | 部分（移动端可录现场） | **不支持**（明确不做会中提示） | 会议级转写 | 否（单会增强笔记） | 有限 | 极简无打扰笔记标杆，主动放弃实时 Cue |
| **Trellus** | 商业销售教练 | 否 | **不支持**（Chrome/CRM 拨号） | **强**（异议卡片置顶+语速提示） | 电话双声道天然分离 | 团队销售复盘 | 闭源 CRM 集成 | 抗刷屏「单卡片置顶」UX 典范，限桌面外呼 |
| **Winn.ai** | 商业销售 Playbook | 否 | **不支持**（Zoom/Meet/Teams） | **强**（MEDDPICC 漏问提醒+竞品卡） | 会议平台参会者轨道 | CRM 自动回填 | 闭源 CRM 集成 | 需求发现与方法论追踪极强，限线上视频会 |
| **Final Round AI / Parakeet AI** | 商业面试副驾驶 | 否 | 弱（主要桌面/网页，仅支持外放绕路） | **强**（秒级流式第一人称话术） | 区分面试官提问流 | 面试复盘报告 | 闭源 | 极致低延迟流式提词，非全天随身外脑 |
| **Otter AI (Sales Agent)** | 商业会议智能 | 否 | 支持录音（Sales Agent 主打线上会） | 中（线上会实时问答/BANT 追踪） | 支持多说话人标记 | 会议摘要与跨会检索 | 闭源生态集成 | 移动端侧重录写与提问，非极简 1–3s 救场卡 |
| **Read AI** | 商业会议智能 | 否 | 支持现场录音 | 弱（偏实时参与度指标与会中问答） | 会议参会者识别 | 跨邮件/聊天/会议报告 | 有限 API/集成 | 强在跨渠道知识图谱与会后分析，弱在现场救场 |
| **Plaud Note / NotePin** | 海外 AI 硬件 | 否（提供 Device SDK/API） | 支持硬件+App | **不支持**（官方明确仅做会后处理） | 会后说话人分离 | 模板化摘要 | **强**（AutoFlow + Zapier MCP + JSON/SDK） | 故意放弃实时转写换取会后高质量精算 |
| **Limitless Pendant** | 海外 AI 穿戴 | 否 | **已停售硬件**（2025.12 被 Meta 收购） | 仅支持既有用户维持至 2026 | 曾支持 | 曾支持每日回顾 | 逐步收缩/导出迁移 | 已被 Meta 收购整合进 Reality Labs，不再可押注 |
| **Bee (Amazon Frontier/Eclipse)** | 海外 AI 穿戴 | 否 | 硬件+App（绑定 Alexa+） | **不支持**（实时转写即删音频，偏待办摘要） | 基础识别 | 支持每日摘要/待办 | **弱**（封闭 Amazon 生态） | 2025.7 被 Amazon 收购，2026.10 推新硬件，偏向消费级生活助理 |
| **TicNote (出门问问)** | 国内/出海硬件 | 否（开放 API Skill + BYOK） | 支持硬件+App | 弱（支持实时转写与摘要，非救场提词） | 支持声纹与说话人拆分 | 会后买方信号/跟进步骤 | **较强**（API Key + BYOK Anthropic/DeepSeek/Qwen） | Shadow AI 2.0 代理能力强，但缺现场秒级救场 UI |
| **钉钉 A1** | 国内办公硬件 | 否 | 硬件+钉钉 App | 中低（企业版**关键词实时提醒预警**） | 支持说话人区分 | 同步钉钉待办/AI 表格 | 绑定钉钉生态 | 有销售关键词预警雏形，但偏企业质检管控且生态封闭 |
| **安克 × 飞书 AI 录音豆** | 国内办公硬件 | 硬件协议被社区逆向开源 | 硬件+飞书 App | 弱（会中实时转写与实时要点/图表总结） | 支持声纹识别 | 飞书妙记/多维表格/知识库 | 飞书开放平台（社区有 BLE 实时流逆向工具） | 硬件形态极佳（10g），社区已打通 BLE 实时流供自托管 |
| **讯飞听见 / 声智 / Get笔记** | 国内音频/知识生态 | 否（开放 API / MCP） | 硬件/App 各自覆盖 | **不支持**（讯飞提供实时转写 API；Get笔记仅做知识库） | 讯飞支持说话人分离 | Get笔记适合做沉淀与检索 | **强**（讯飞 WebSocket STT；Get笔记 OpenAPI + MCP） | 极佳的底层积木（中文 ASR + MCP 个人知识库），非现成前台产品 |

---

## 三、分赛道深度调研

### 类别 1：开源 / 可自托管的实时 AI 监听与提词项目

#### 1. Omi（`BasedHardware/omi`）—— 最贴近 Telecue 后端底座的开源生态
- **官方仓库与文档**：[github.com/BasedHardware/omi](https://github.com/BasedHardware/omi)、[docs.omi.me](https://docs.omi.me/)
- **无硬件 Phone-Only 模式与 Android 支持**：官方明确支持**不买任何项链/眼镜硬件**，直接用 Flutter 编写的 Android/iOS App 通过手机麦克风进行实时采集、转写并沉淀记忆（[omi.me](https://www.omi.me/)、[docs.omi.me](https://docs.omi.me/)）。官方文档特别提醒：Android 端需关闭电池优化/后台限制，防止系统杀掉实时 Webhook 与推送进程。
- **声纹归属（Speech Profile）**：内置 **Speech Profile** 注册与说话人分离（依托 Deepgram/Soniox/Speechmatics 等 STT 引擎及声纹层），用于区分佩戴者（Owner）与他人（Interlocutor）（[github.com/BasedHardware/omi](https://github.com/BasedHardware/omi)、[docs.omi.me](https://docs.omi.me/)）。
  - *重要踩坑记录*：仓库 Issue 中曾记录开启 Custom Live STT 时可能绕过本地 Speech Profile 匹配，说明**自定义 ASR 链路必须显式保留声纹归属模块**。
- **自定义 Agent 与 Webhook 插件体系**：Omi 的 Integration Apps（[docs.omi.me/doc/developer/apps/Integrations](https://docs.omi.me/doc/developer/apps/Integrations)）原生提供四类关键 Webhook：
  1. **Real-Time Transcript Webhook**：对话进行中实时推送转写片段；
  2. **Audio Bytes Webhook**：按配置间隔（如每 10 秒）推送原始 PCM16 音频流；
  3. **Memory Creation Webhook**：会话结束保存记忆时触发；
  4. **Day Summary Webhook**：每日汇总触发——几乎天然对应 Telecue 的 **Daily Review** 钩子。
- **实时提示与致命限制（Proactive Notifications）**：外部服务可通过 `POST https://api.omi.me/v2/integrations/{app_id}/notification` 向用户发送直接或 AI 生成的主动通知（[docs.omi.me/doc/developer/apps/Notifications](https://docs.omi.me/doc/developer/apps/Notifications)）。但官方接口存在硬性限流：**每个用户每个 App 每 30 秒最多 1 条通知**，且交互载体是手机系统通知栏而非专属的实时救场舞台。因此，直接套壳 Omi 官方 App 做 1–3 秒高频救场体验会非常割裂。
- **自托管能力**：全栈 MIT 开源（固件 + Flutter 客户端 + FastAPI/Firebase/Pinecone/Redis 后端），提供本地模拟器与开发套件，但完整自托管依赖的云服务组件较重（Firebase + 向量库 + Redis）。

#### 2. Glass（`pickle-com/glass`）
- **官方仓库**：[github.com/pickle-com/glass](https://github.com/pickle-com/glass)
- **定位与能力**：开源版 Cluely，实时捕获桌面屏幕内容与系统/麦克风音频，以极简透明浮窗提供上下文感知的实时回答与会议总结。
- **与 Telecue 的差距**：**纯桌面端（macOS / Windows）**，无 Android 移动客户端，依赖桌面窗口叠加与屏幕上下文，不适配手机端线下当面销售场景。

#### 3. Anarlog（原 Hyprnote，`fastrepl/anarlog`）与 Meetily（`Zackriya-Solutions/meetily`）
- **官方仓库**：[github.com/fastrepl/anarlog](https://github.com/fastrepl/anarlog)（原 Hyprnote，后一度更名 Char 并拆分出待办笔记分支 `fastrepl/char`）、[github.com/Zackriya-Solutions/meetily](https://github.com/Zackriya-Solutions/meetily)
- **定位与能力**：
  - **Anarlog**：基于 Tauri/Rust 的本地优先 AI 会议笔记本（开源版 Granola），支持 macOS/Windows/Linux，无会议 Bot，专注会后结合人工笔记生成结构化纪要。
  - **Meetily**：隐私优先的自托管会议助手，支持本地 Whisper/Parakeet 实时转写与本地 LLM 总结，同样仅面向 macOS/Windows/Linux 桌面端。
- **与 Telecue 的差距**：两者皆为**桌面端会后笔记/纪要工具**，无 Android 原生端，也不提供实时销售救场 Cue。

#### 4. Android 端开源实时提词参考：`alexandrmotologa/stealth-voice-copilot`
- **官方仓库**：[github.com/alexandrmotologa/stealth-voice-copilot](https://github.com/alexandrmotologa/stealth-voice-copilot)
- **定位与能力**：少见的**专为 Android 打造的开源实时语音提词/面试副驾驶**。特点包括：AMOLED 暗黑低调提词界面、专业术语规范化、支持云端（Gemini / Groq）与端侧推理（MediaPipe LLM / Google Tensor NPU）、内置局域网 WebSocket 镜像（可投屏到笔记本浏览器）、本地 PDF 简历解析及快捷追问微操作。
- **与 Telecue 的差距**：它验证了 Android 端实时流式拾音 + 暗黑一瞥式提词卡的可行性，但范围停留在单次面试问答，**缺乏 Owner 声纹分离、Seller Profile 知识边界抑噪、全天 Session 管理、Daily Review 以及外部自定义 Agent 编排**。

---

### 类别 2：商业实时 AI 会议 / 销售提词副驾驶

#### 1. Hedy AI（`hedy.ai`）—— 商业赛道唯一打通「Android 线下实时教练 + MCP/API」的黑马
- **官方来源**：[hedy.ai](https://hedy.ai/)（另有官方 API 域名 `api.hedy.bot` / `eu-api.hedy.bot` 及 Google Play / App Store 官方页）
- **核心能力**：
  - **真·移动端线下实时教练**：提供原生 **Android、iOS、Apple Watch** 及 macOS/Windows 客户端；无需拉入会议 Bot，原生支持**线下当面沟通（In-Person）、1-on-1、独白练习与线上会议**，支持 30+ 语言，并在对话进行中实时给出谈话要点（talking points）与战略性追问（follow-up questions）。
  - **上下文知识与跨会话记忆**：支持导入项目背景/资料锚定实时建议，并按 Topic 自动归类跨会议内容、支持自然语言检索历史会话。
  - **开放生态**：Pro 订阅（约 $12.99/月，免费版约 5 小时/月）开放 **REST API**、**实时生命周期 Webhook**（支持 `session.created`、`session.ended`、`highlight.created`、`suggestion.created` 等事件）以及 **MCP Server**（对接 Claude、ChatGPT、Cursor 与 Zapier/Make/n8n）。
- **与 Telecue 的核心差距**：
  1. Webhook 属于**单向出站通知**，你无法把自己的自定义 Agent 设为它的「实时大脑」来接管并渲染 1–3 秒 Cue 卡片；
  2. 缺少面向创始人的 **Owner 声纹注册**（区分谁在说话以决定「救场」还是「记承诺」）与 **Seller Profile** 知识边界抑制；
  3. 缺少面向销售成长的日终 **Daily Review**（系统化提取口头承诺、需求盲区与销售沟通升级建议）。

#### 2. Cluely（`cluely.com`）
- **官方来源**：[cluely.com](https://cluely.com/)
- **核心能力**：主打实时桌面隐蔽覆盖层（macOS/Windows），在视频通话/面试/销售场景中提供秒级即时回答、事实核查（fact-checking）、谈话要点与实时/会后表现评分卡（missed opportunity 提示）。
- **局限**：重度绑定桌面屏幕与线上视频通话环境，并非面向 Android 手机的线下随身外脑，也不支持自托管或插拔自定义 Agent。

#### 3. Trellus（`trellus.ai`）与 Winn.ai（`winn.ai`）—— 实时销售提词的 UX 标杆
- **官方来源**：[trellus.ai](https://trellus.ai/)、[winn.ai](https://winn.ai/)
- **核心能力**：
  - **Trellus**：深度寄生于桌面 CRM 拨号器与 Chrome 插件，提供实时转写、**异议处理提示卡（最新一条置顶固定）**以及语速/说话占比实时教练。
  - **Winn.ai**：聚焦 Zoom / Google Meet / Microsoft Teams，实时追踪销售方法论（如 MEDDPICC），在销售漏问关键发现问题时即时提醒，并自动弹出竞品话术与社会证明（social proof），会后自动回填 CRM。
- **局限**：两者**完全不支持移动手机端与线下当面会谈**，且面向标准 B2B 销售团队（重 CRM 流程），不适合作为技术创始人随身携带的个人外部大脑。

#### 4. Final Round AI（`finalroundai.com`）与 Parakeet AI（`parakeet-ai.com`）
- **官方来源**：[finalroundai.com](https://www.finalroundai.com/)、[parakeet-ai.com](https://parakeet-ai.com/)
- **核心能力**：专攻高压力实时问答（面试场景），监听音频流并在几秒内流式吐出第一人称结构化回答。Final Round AI 提供专门的 *"Phone or in-person"* 音频源预设，但本质上仍是让桌面端麦克风去拾取外放电话或现场声音，在电脑屏幕上显示提词；Parakeet AI 同样以浏览器/桌面为主（兼容手机网页布局）。
- **局限**：场景局限于“逐题背答案”，无长期记忆、无日常多会话复盘、无个人知识库/Agent 插件体系，且在真实线下商务会谈中直接照念长段话术非常僵硬。

#### 5. Granola（`granola.ai`）、Otter.ai（Sales Agent，`otter.ai`）与 Read AI（`read.ai`）
- **官方来源**：[granola.ai](https://www.granola.ai/)、[otter.ai](https://otter.ai/)、[read.ai](https://www.read.ai/)
- **Granola**：支持本地设备（含移动端）捕获线下对话音频，但产品哲学**明确拒绝会中弹窗或实时教练提示**，专注把用户的零散手记与完整转写融合成高质量会后纪要。
- **Otter.ai（Sales Agent）**：Android/iOS App 可直接录制线下会议；其 **Otter Sales Agent / Meeting Agent** 支持会中实时洞察、BANT/MEDDPICC 框架追踪与实时对话提问。但核心实时教练能力主战场仍是线上 Zoom/Meet 销售会议，移动端体验仍偏「录音+实时字幕+聊天问答」，并非极简 1–3 秒防刷屏救场 Cue UI，也无法自托管。
- **Read AI**：移动端支持线下录音，强项在于将会议、邮件、聊天打通构建跨渠道个人知识图谱并提供 Search Copilot 与参会情绪/互动指标分析，但不提供针对知识盲区/异议的实时救场卡片。

---

### 类别 3：随身 AI 硬件 / 录音豆生态（海外与国内）

#### 海外阵营：全面转向「会后精算」或被巨头收编
1. **Plaud Note / NotePin & Plaud App（`plaud.ai`）**
   - **官方来源**：[plaud.ai](https://www.plaud.ai/)、Zapier 官方集成页
   - **实时能力真相**：Plaud 官方**明确不支持实时流式转写与会中救场提示**，其架构刻意选择「录完同步后再做会后全上下文处理（Plaud Intelligence）」，以换取更高的说话人分离精度、专业术语识别和多维度结构化模板。
   - **开放性与 Agent**：会后自动化非常成熟——内置 **AutoFlow** 规则自动套用模板，官方接入 **Zapier（`Transcript & Summary Ready` 触发器）与 Zapier MCP**（可直连 Claude/ChatGPT/Cursor），并向开发者提供 JSON/Webhook 导出与 Device SDK/API。
2. **Limitless Pendant / App（`limitless.ai`）—— 2025/2026 现状核实**
   - **官方动态**：Limitless（原 Rewind AI）已于 **2025 年底被 Meta 正式收购**，团队并入 Meta Reality Labs 研发未来 AI 穿戴硬件（[limitless.ai](https://www.limitless.ai/) 及多家权威科技媒体同期报道）。
   - **停售与日落**：Limitless 已于 **2025 年 12 月 5 日永久停止销售新 Pendant 硬件**；既有硬件用户被免费切换至 Unlimited 计划并承诺维护至 **2026 年全年**；原 Rewind 桌面录屏等功能及部分地区（EU/UK）服务同步下线或受限，官方建议用户导出历史数据。**结论：不可再作为长期工具或依赖底座。**
3. **Bee Pioneer → Amazon Bee Frontier / Eclipse（`bee.computer`）—— 2025/2026 现状核实**
   - **官方动态**：**2025 年 7 月被 Amazon 收购**；随后于 **2026 年 10 月**，Amazon 正式发布新一代硬件 **Bee Frontier**（手环/领夹形态）与 **Bee Eclipse**（磁吸手机背面），深度整合进 **Alexa+** 与 Amazon 购物/生活任务体系（[aboutamazon.com](https://www.aboutamazon.com/)、[bee.computer](https://www.bee.computer/)）。
   - **能力与局限**：主打全天候环境音频采集、实时转写后即刻销毁原始音频以强调隐私，并自动沉淀每日摘要与待办。**不提供实时销售救场提示，也不开放自托管自定义 Agent 接口**，已完全演化为 Amazon 封闭生态的消费级随身助理。

#### 国内阵营：硬件形态极佳、中文转写强，但聚焦「会中实时摘要 / 企业质检 / 知识沉淀」
4. **出门问问 TicNote / TicNote Pods 4G & Shadow AI（`ticnote.com` / `mobvoi.com`）**
   - **官方来源**：[ticnote.com](https://www.ticnote.com/)、[mobvoi.com](https://www.mobvoi.com/)
   - **实时能力**：支持录音过程中的**实时转写、实时翻译及实时阶段性摘要**（如 TicNote Pods 4G），支持 120+ 语言与声纹说话人拆分；会后可生成包含“买方信号、交易阶段、下一步行动”的结构化销售纪要，核心亮点是内置 **Shadow AI 2.0 Agent**（跨文档深度研究、思维导图、一键生成跟进邮件/提案）。
   - **开放性与 Agent**：在商业硬件里开放度领先——高阶方案提供 **TicNote API Skill（API Key 导出转写/摘要）**，且 App 内支持配置**第三方大模型 Key（BYOK：Anthropic、DeepSeek、Qwen 等）**。
   - **短板**：实时界面主打「转写流 + 阶段性摘要」，并非面向创始人临场盲区的 1–3 秒精简救场 Cue 卡片，也无法自定义实时触发门控逻辑。
5. **钉钉 A1（DingTalk A1，`dingtalk.com`）**
   - **官方来源**：[dingtalk.com](https://www.dingtalk.com/)
   - **实时能力**：3.8mm 磁吸名片形态，支持实时转写可见、多语种同传。值得注意的是，**钉钉 A1 企业版支持「自定义关键词提醒预警」**，在销售拜访或商务谈判中触发预设关键词时可进行实时提醒/预警，并将销售沟通纪要与自定义洞察自动写入钉钉 **AI 表格** / CRM。
   - **短板**：其「实时提醒」本质是面向企业销售合规与管理视角的**关键词规则预警**，而非基于个人知识边界动态生成深度救场话术或概念解码的个人副驾驶，且深度锁死在钉钉企业生态内。
6. **安克 × 飞书 AI 录音豆（海外版 Soundcore Work D3200，`feishu.cn`）**
   - **官方来源**：[feishu.cn](https://www.feishu.cn/) 及 GitHub 开源逆向项目
   - **实时能力**：约 10g 无感磁吸/领夹豆形态，支持双击物理打点、5 米收音、声纹识别，蓝牙连手机后可在飞书内**实时查看语音转写、实时 AI 要点总结甚至可视化图表**，会后直接沉淀进飞书妙记、多维表格、知识问答与 Aily 智能体。
   - **意外亮点（极客/自托管路径）**：GitHub 社区已逆向了 Soundcore Work D3200 的 BLE 蓝牙协议（含加密握手）与 Wi-Fi SoftAP 导出机制，实现了脱离官方 App 的 **BLE 实时流式音频抓取 + 自托管/Soniox 实时转写**。这意味着未来 Telecue 若需要硬件外挂拾音，这类低价成熟硬件具备“软硬解耦”的潜力。
7. **讯飞听见 / 未来智能 iFLYBUDS（`iflyrec.com` / `xfyun.cn`）、声智 SoundAI（`soundai.com`）与 Get笔记（`biji.com`）**
   - **官方来源**：[iflyrec.com](https://www.iflyrec.com/)、[xfyun.cn](https://www.xfyun.cn/)、[soundai.com](https://www.soundai.com/)、[biji.com](https://www.biji.com/)
   - **核心定位**：
     - **讯飞/未来智能**：硬件聚焦办公耳机录音与会后纪要，但**讯飞开放平台**提供了国内极其成熟的 **实时语音转写 WebSocket API**（支持自定义专业热词、智能标点、说话人分离），是 Telecue 中文场景极佳的底层 STT 备选组件。
     - **声智（SoundAI）**：主打开放式 AI 耳机硬件与 **Azero Router** 声学前端/远场降噪与多模态算法路由 SDK，偏底层声学与 OEM 方案，非终端销售提词软件。
     - **Get笔记（得到大脑）**：不做实时现场提词，但 2026 年已全面开放 **OpenAPI（如流式 `/knowledge/search`）+ MCP Server + Skills**（原生兼容 Claude Desktop、Cursor、OpenClaw 等）。它非常适合作为 Telecue 的**外部个人知识库/日终复盘沉淀后端**，而不是替代 Telecue 的现场前台。

---

## 四、如果明天就想用：最接近的 3 个现成替代方案与明确缺失

如果暂时不从零开发 Telecue，目前能立刻上手、最贴近「移动端实时 Seller 提示 + 日终复盘 + 自定义 Agent」的 3 个组合如下：

### 方案 A：Hedy AI（Pro 订阅 + MCP / Webhook）—— 最接近的商业成品
- **立刻能做到**：拿 Android 手机打开 In-Person 模式即可线下拾音，实时在手机屏上获得对话要点与追问建议；会后通过 Webhook / MCP 自动把会话喂给你的外部 Agent 做复盘。
- **明确缺失**：
  1. **实时大脑不可替换**：你的自定义 Agent 只能做“事后诸葛亮”，无法接管现场 1–3 秒的 Cue 决策与知识库实时 RAG 救场；
  2. **无 Owner 声纹 + Seller Profile 抑噪**：无法精准区分「客户抛出的异议（需立即救场）」与「你自己说的承诺（需记入 Daily Review）」，也难以按你的真实技术/产品边界过滤废话；
  3. **无创始人视角 Daily Review**：默认产出偏向常规会议纪要，而非“今日新概念 + 客户真实需求 + 你的口头承诺 + 销售沟通改进点”。

### 方案 B：Omi Android（Phone-Only 模式）+ 自建实时 Webhook Agent —— 最接近的开源组装方案
- **立刻能做到**：免买硬件直接装 Omi Android App；录入 Speech Profile 区分 Owner 与 Interlocutor；把 Real-Time Transcript Webhook 和 Day Summary Webhook 全部指向你自己的自定义 Agent + 个人知识库。
- **明确缺失**：
  1. **现场救场体验硬伤**：Omi 没有专门的实时 Cue 卡片舞台 UI；Proactive Notification 接口不仅走杂乱的系统通知栏，还被 **30 秒/次硬限流**锁死，连续追问或突发盲区根本来不及救场；
  2. **后端偏重**：若想完全自托管并移除 30 秒限流，需要自己部署 Firebase/FastAPI/Redis/Pinecone 栈并魔改 Flutter 客户端——做到这一步其实已经接近半自研。

### 方案 C：国内硬件（TicNote 或 飞书录音豆）+ Get笔记 MCP / 自建日终 Agent —— 中文高准确率“半步妥协”方案
- **立刻能做到**：极佳的中文线下远场拾音、实时转写/实时摘要，以及会后极高完成度的知识沉淀（TicNote 可 BYOK 接 DeepSeek/Claude 并走 API 导出；Get笔记 MCP 可直接挂载进你的个人 Agent 做 Daily Review）。
- **明确缺失**：
  1. **完全缺少 1–3 秒临场救场 Cue UI**：录音期间手机端展示的是长篇滚动字幕或大段实时摘要，**在客户面前根本无法“一瞥救场”**；
  2. **无法在会话中按 Seller Profile 主动触发异议解码或漏问提醒**。

> **结论**：没有任何现成产品同时满足「**Android 线下无感拾音 + Owner/Interlocutor 声纹区分 + 1–3 秒抗刷屏实时救场 Cue UI + 创始人 Seller Daily Review + 可插拔自定义 Agent**」。**Telecue 的产品定位切中了真实存在的缝隙，不是重复造轮子。**

---

## 五、来自头部竞品的 UX 与架构核心启示

综合 Cluely、Trellus、Winn.ai、Hedy、Omi、Plaud 与 `stealth-voice-copilot` 的实战设计，Telecue 在产品设计与工程架构上应直接吸收以下 5 条硬核经验：

### 1. 抗刷屏与「一瞥可读」UI 设计（Anti-Spam & Glanceability）
- **单活跃槽位（Single Active Slot）而非消息流**：借鉴 Trellus 的「最新异议卡片固定置顶」与 Cluely 的极简主容器，不要把实时 **Cue** 做成不断上滚的聊天流或满屏弹窗。屏幕上永远只有**一个视觉焦点的主 Cue 槽位**（配合 AMOLED 暗黑高对比度卡片，借鉴 `stealth-voice-copilot`），每张卡严格限制在 **1–2 行极短要点**（让 Owner 用余光 0.5 秒扫完，不打断眼神交流）。
- **严格优先级抢占（Priority Preemption）**：定义清晰的触发优先级——例如 `直接异议 / 知识盲区救场` > `陌生术语/竞品解码` > `需求缺口与高杠杆追问`。当高优先级 Cue 处于活跃展示期，低优先级信号直接静默丢弃，不抢屏。
- **轻手势反馈闭环**：提供极低成本的单手轻触/滑动「已读/忽略（Dismiss）」，同时将其作为隐式负反馈写入 **Seller Profile**（“这个概念我其实懂，以后别再弹”）。

### 2. 冷却时间与状态去重（Dwell Time & Topic Cooldown）
- **最小停留时间（Minimum Dwell Time，4–7 秒）**：即使对话还在继续滚动，一旦一张高价值 Cue 上屏，至少稳定停留 4–7 秒，避免文字每 800ms 闪烁切换导致眼花。
- **按主题冷却（Topic-Scoped Cooldown，60–120 秒），而非 Omi 式的全局硬限流**：客户常会反复强调同一个异议（如价格贵），必须用语义去重把同主题合并为同一状态，触发后对该主题锁定 60–120 秒；但若客户 10 秒后突然抛出一句**全新竞品或陌生技术名词**，高优先级新主题应允许立刻抢占上屏（克服 Omi 全局 30 秒死锁的缺陷）。

### 3. 快慢双通道架构（Fast Cue vs Deep Memory / Daily Review）
- **快通道（1–3 秒端到端延迟预算）**：
  - 采用流式 WebSocket STT（如 Soniox / Deepgram / 讯飞实时转写）+ 轻量级意图门控模型（先极速判断“要不要出手”，绝大多数废话直接短路不调大模型）+ 紧凑的 **Seller Profile** / 本地热知识检索 + 轻量流式 LLM 生成 1–2 行 **Cue**。
  - **感知延迟优化**：借鉴主流副驾驶的「乐观骨架屏（Optimistic Shimmer）」，当检测到 Interlocutor 抛出复杂问题时，主槽位先出现克制的呼吸微光（“正在检索/凝练…”），让 Owner 心里有底，避免空屏干等。
- **慢通道（借鉴 Plaud & Granola 的会后精算哲学）**：
  - **Session** 结束后与日终，再用完整音频/全量 **Utterance** 跑离线高精度精校、全上下文声纹复核与深度推理，生成 **Daily Review**（新概念沉淀、客户需求洞察、**Owner** 口头承诺清单、Seller 沟通升级建议），并开放标准化 **Webhook / MCP 接口**对接外部个人知识库（如 Get笔记 / Obsidian / 自定义 Agent）。

### 4. 声纹归属直接驱动业务逻辑（Owner vs Interlocutor）
- Omi 的 Speech Profile 证明移动端单麦也可以做基础佩戴者声纹识别，但必须避开其“自定义 STT 绕过声纹”的架构坑：声纹 Embedding 校验应独立于具体 STT 供应商，贴在音频分段层执行，并显式保留 Telecue 词表中的三态标签：**`Owner` / `Interlocutor` / `Uncertain`**。
- 业务分流清晰化：
  - **`Interlocutor` 的 Utterance** → 高权重驱动快通道（异议救场、陌生术语解码、需求追问）；
  - **`Owner` 的 Utterance** → 默认抑制“教你怎么答”的救场卡（除非 Owner 明显卡壳/自相矛盾），重点送入慢通道提取 **Owner 口头承诺** 与 **销售沟通改进点**；
  - **`Uncertain` 的 Utterance** → 提高救场触发阈值，仅对高确定性的陌生专有名词做无害的轻量术语解码。

### 5. 手机优先（Phone-First），音频输入抽象留给未来硬件豆
- Omi Phone-Only 与 Hedy 的成功表明：**第一版绝不要被定制硬件拖死**，Android 手机原生拾音就能跑通 80% 的咖啡馆/会议室当面场景。
- 但 Plaud / 飞书录音豆 / 钉钉 A1 也证明了「10g 领夹/磁吸硬件」在全天候无感采集上的巨大优势。因此 Telecue 只需在底层把音频输入抽象为标准的 `AudioStreamSource`（支持手机麦克风、蓝牙耳机、以及未来开放/社区逆向的 BLE Opus 录音豆流），即可实现**软件先行验证闭环、硬件随时热插拔扩展**。

---

## 六、主要一手信源索引

- **Omi (`BasedHardware/omi`)**：[GitHub 仓库](https://github.com/BasedHardware/omi)｜[官方首页](https://www.omi.me/)｜[开发者文档](https://docs.omi.me/)｜[Integration Apps](https://docs.omi.me/doc/developer/apps/Integrations)｜[Notifications API](https://docs.omi.me/doc/developer/apps/Notifications)
- **其他开源项目**：[Glass (`pickle-com/glass`)](https://github.com/pickle-com/glass)｜[Anarlog / 原 Hyprnote (`fastrepl/anarlog`)](https://github.com/fastrepl/anarlog)｜[Meetily (`Zackriya-Solutions/meetily`)](https://github.com/Zackriya-Solutions/meetily)｜[Android 开源提词 (`alexandrmotologa/stealth-voice-copilot`)](https://github.com/alexandrmotologa/stealth-voice-copilot)
- **商业实时副驾驶**：[Hedy AI](https://hedy.ai/)｜[Cluely](https://cluely.com/)｜[Granola](https://www.granola.ai/)｜[Trellus](https://trellus.ai/)｜[Winn.ai](https://winn.ai/)｜[Final Round AI](https://www.finalroundai.com/)｜[Parakeet AI](https://parakeet-ai.com/)｜[Otter.ai](https://otter.ai/)｜[Read AI](https://www.read.ai/)
- **海外穿戴与硬件**：[Plaud](https://www.plaud.ai/)｜[Limitless](https://www.limitless.ai/)｜[Bee](https://www.bee.computer/)｜[Amazon 官方发布新闻室](https://www.aboutamazon.com/)
- **国内硬件与生态**：[TicNote](https://www.ticnote.com/)｜[出门问问 Mobvoi](https://www.mobvoi.com/)｜[钉钉 DingTalk](https://www.dingtalk.com/)｜[飞书 Feishu](https://www.feishu.cn/)｜[讯飞听见](https://www.iflyrec.com/)｜[讯飞开放平台](https://www.xfyun.cn/)｜[声智 SoundAI](https://www.soundai.com/)｜[Get笔记](https://www.biji.com/)
