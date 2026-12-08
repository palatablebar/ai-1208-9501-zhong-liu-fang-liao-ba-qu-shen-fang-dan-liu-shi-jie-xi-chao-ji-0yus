> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# onco_plan_stream — 肿瘤放疗靶区审方单流式解析与超剂量医嘱早拦

`onco_plan_stream` 是一个面向肿瘤放射治疗计划审方场景的纯 Python 3.11 标准库流式解析与临床安全校验服务。系统接收放疗物理师或辅助生成系统输出的混合 XML 流式审方报文（`<rationale>...</rationale>` 与 `<dose_call ...>...</dose_call>`），在任意字节分块边界下保持解析结果严格等价，对只读临床推理注释执行增量早吐，对涉及靶区加量或危及器官（OAR）暴露的改量医嘱执行整帧缓冲校验与超剂量早期拦截，并基于 SQLite WAL 持久化协议版本、审方会话水位与幂等提交台账。

## 核心能力

- **任意分块等价增量解析**：逐字节切分、随机块切分（1–17 字节）与整包输入产出完全一致的事件序列、原文字符偏移和字节偏移；正确处理流首 UTF-8 BOM、跨块多字节中文解剖名/组合字符与非法续字节自愈。
- **有界读缓冲与背压保护**：按患者会话隔离有界 `bytearray` 读窗口与偏移游标，避免二次拷贝与内存无限增长，超限时返回显式背压错误。
- **嵌套协议状态机与超深防护**：解析 `<rationale>`、`<dose_call>` 及子元素 `<oar_check>`、`<beam>`，拦截非法状态转移、未闭合标签/引号与超深嵌套，并重同步至下一合法帧起始边界。
- **危及器官（OAR）上限校核与多规则冲突裁决**：采用十进制精确计算物理剂量、生物有效剂量（BED）与等效 2 Gy 分次剂量（EQD2）；当通用区域规则与特异器官/再程放疗规则冲突时，确定性按最严上限执行超剂量早拦。
- **双轨裁决与故障隔离**：普通 `<rationale>` 注释实时增量释放；高危 `<dose_call>` 整帧缓冲直至通过白名单、剂量上限与协议版本校核后方原子落盘，畸形半包与超限医嘱隔离至独立隔离舱且不污染后续帧。
- **SQLite WAL 协议版本传播与乐观锁**：支持剂量协议版本发布、切换与回滚；版本回滚或会话撤回时同步冻结旧版陈旧未闭半帧，并通过幂等键与乐观锁修订号防止重复提交与并发覆盖。

## 目录结构

```text
onco_plan_stream/
├── config/defaults.json              # 默认剂量协议、缓冲配额与运行参数
├── docs/DESIGN.md                    # 架构设计、模块依赖图与状态传播说明
├── docs/SPEC.md                      # 报文协议、OAR 约束、CLI 与 HTTP 接口规范
├── src/onco_plan_stream/
│   ├── beam_chunk_intake/            # 流式分块接入、多患者会话路由与有界读缓冲
│   ├── utf8_anatomy_decoder/         # 跨块 UTF-8 解剖名称、BOM 与非法续字节自愈解码
│   ├── tag_lex_scanner/              # 增量 XML 标签词法状态机与引号转义续接
│   ├── dosimetry_fsm/                # 思考段与剂量调用段嵌套协议状态机
│   ├── oar_dose_guard/               # 危及器官剂量上限、分次约束与协议白名单校验
│   ├── early_emit_arbiter/           # 注释增量早吐与改量指令整帧缓冲裁决
│   ├── malformed_plan_jail/          # 畸形半包、超剂量与陈旧半帧隔离及重同步
│   ├── review_ledger_wal/            # SQLite WAL 协议版本、会话水位与幂等台账
│   ├── dose_stream_probe/            # 随机字节切分等价对拍、背压配额与吞吐基准
│   ├── coordinator.py                # 端到端审方编排门面
│   ├── cli.py                        # 命令行入口（demo / bench / fuzz / serve）
│   └── http_api.py                   # 标准库 ThreadingHTTPServer API 服务
└── tests/                            # 分模块单元测试与 CLI/HTTP 集成测试
```

## 快速运行（零第三方依赖，Python 3.11+）

```bash
# 运行全部单元测试与接口测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 演示端到端放疗审方流（含超剂量早拦与版本回滚冻结）
PYTHONPATH=src python3 -m onco_plan_stream.cli demo

# 运行吞吐、P95 时延与峰值内存基准
PYTHONPATH=src python3 -m onco_plan_stream.cli bench --items 600

# 运行三态切分等价与对抗畸形流验证
PYTHONPATH=src python3 -m onco_plan_stream.cli fuzz --seed 42 --iterations 40

# 启动 HTTP API 服务（默认监听 8000）
PYTHONPATH=src python3 -m onco_plan_stream.cli serve --host 0.0.0.0 --port 8000
```

## 容器部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18330/healthz
curl -fsS http://127.0.0.1:18330/routes
```
