# 架构设计文档（onco_plan_stream）

## 1. 设计目标

肿瘤放射治疗计划在物理师审方与自动辅助规划交互期间，会以分块字节流形式连续输出临床推理说明（`<rationale>`）与结构化剂量处方指令（`<dose_call>`）。系统需要同时满足以下工程要求：

1. **分块边界无关性**：无论是按单字节、任意随机小分块还是整包投递，解析产生的临床事件、危及器官剂量校核结果以及原文字符/字节偏移锚点完全一致。
2. **有界内存与线性吞吐**：多患者并发审方时，每个会话占用严格有界的流式读缓冲，避免不断拼接长字符串或长字节串带来的二次开销。
3. **双轨时效与安全裁决**：只读推理注释一旦完成安全切片即可增量下发前端展示；涉及靶区加量、分次修改或射野调整的指令必须整帧缓冲并完成危及器官（OAR）上限校核后方可提交。
4. **故障局部隔离与续流恢复**：遇到截断尾包、非法 UTF-8 续字节、未闭合属性引号、非法嵌套或超剂量医嘱时，仅将当前受损帧送入隔离舱并重同步到下一个合法帧边界，不破坏同会话后续合规处方。
5. **版本一致与事务可追溯**：剂量协议版本、审方会话水位、核准计划与隔离记录持久化于 SQLite WAL；协议升版或回滚时，陈旧会话的未闭合半帧与提交被即时冻结阻断。

## 2. 模块分层与无环依赖图（DAG）

所有业务子包均放置在 `src/onco_plan_stream/` 下，并仅通过公开契约（`contracts.py`）、服务门面（`service.py`）与包入口（`__init__.py`）衔接，依赖关系构成严格有向无环图：

```text
Layer 0 (基础存储与编码解码)
  ├── review_ledger_wal      SQLite WAL 剂量协议版本、会话水位、乐观锁与幂等台账
  └── utf8_anatomy_decoder   跨块 UTF-8 解剖名解码、流首 BOM 剥离与非法字节自愈

Layer 1 (流式接入与增量词法)
  ├── beam_chunk_intake      多患者会话路由、协议版本绑定与有界读缓冲  --> review_ledger_wal
  └── tag_lex_scanner        增量 XML 词法状态机、引号转义与半截属性续接  --> utf8_anatomy_decoder

Layer 2 (协议语法状态机)
  └── dosimetry_fsm          思考段/剂量调用段嵌套状态机与超深防护       --> tag_lex_scanner, review_ledger_wal

Layer 3 (临床安全校验与故障隔离)
  ├── oar_dose_guard         OAR 上限、BED/EQD2、白名单与冲突规则最严裁决 --> dosimetry_fsm, review_ledger_wal
  └── malformed_plan_jail    畸形半包/超剂量/截断尾帧隔离与重同步恢复     --> dosimetry_fsm, oar_dose_guard, review_ledger_wal

Layer 4 (业务提交裁决)
  └── early_emit_arbiter     注释增量早吐 vs 改量整帧缓冲与原子落盘       --> dosimetry_fsm, oar_dose_guard, malformed_plan_jail, review_ledger_wal

Layer 5 (等价对拍与性能验证)
  └── dose_stream_probe      三态切分等价对拍、背压红线与吞吐/内存基准    --> 上述全部业务子包
```

顶层 `coordinator.py` 将上述子包装配为统一的 `OncoPlanReviewCoordinator`，分别供 `cli.py` 与 `http_api.py` 调用。

## 3. 跨模块状态与协议版本传播

审方生命周期的状态流转遵循单向事务传播路径：

1. **协议发布与激活**：`review_ledger_wal` 维护物理剂量协议表（`protocol_versions`）与全局版本世代（`lock_rev`）。每次发布新协议或执行版本回滚，均在写事务中校验乐观锁并原子更新当前激活版本。
2. **会话版本绑定**：`beam_chunk_intake` 新建患者审方会话时，从 `review_ledger_wal` 读取目标协议版本，在会话元数据与持久化表 `review_sessions` 中锁定 `bound_protocol_version` 与 `version_epoch`。
3. **解析与校核同版本执行**：原始分块经 `beam_chunk_intake` 有界窗口排出后，依次通过 `utf8_anatomy_decoder` -> `tag_lex_scanner` -> `dosimetry_fsm` -> `oar_dose_guard`。`dosimetry_fsm` 与 `oar_dose_guard` 均依据该会话绑定的协议快照校验标签、动作枚举、治疗模式及危及器官剂量上限。
4. **原子提交与水位推进**：`early_emit_arbiter` 对合法 `<rationale>` 执行增量早吐并写入事件流；对 `<dose_call>` 整帧缓冲并完成 `oar_dose_guard` 校核，核准前再次比对 `review_ledger_wal` 的当前激活版本与会话锁定版本、校验幂等键与会话乐观锁，通过后原子落盘并推进字节/字符消费水位。
5. **版本回滚或撤回冻结**：当物理室执行协议回滚、紧急升版或撤回会话时，`review_ledger_wal` 将旧版本在途会话标记为 `FROZEN` 并递增 `version_epoch`，同时通知 `malformed_plan_jail` 将未闭合半帧冻结归档至隔离舱，彻底阻断陈旧会话的脏提交。

## 4. 关键数据结构与资源约束

- **有界滑窗缓冲**：`beam_chunk_intake` 使用单一 `bytearray` 配合 `read_offset` 游标读取数据，仅当已消费前缀超过阈值时执行一次原位左移，消除高频分片拼接引起的内存拷贝放大；同时维护单会话配额与全局内存配额。
- **双偏移追踪**：`utf8_anatomy_decoder` 同步维护 `byte_offset` 与 `char_offset`，流首 BOM（`EF BB BF`）剥离时推进字节偏移但保持逻辑正文字符偏移从 `0` 起算，保证中文肿瘤靶区与危及器官名称跨块拼接后的位置锚点精准对齐。
- **SQLite WAL 并发安全**：`review_ledger_wal` 启用 `journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`，以 `threading.RLock` 与 `BEGIN IMMEDIATE` 事务保护并发写入，并利用唯一索引实现幂等键去重。
