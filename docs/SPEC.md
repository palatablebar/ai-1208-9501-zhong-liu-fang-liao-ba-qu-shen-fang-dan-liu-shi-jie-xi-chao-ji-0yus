# 协议与接口规范（onco_plan_stream）

## 1. 审方流式报文语法

审方字节流采用 UTF-8 编码（兼容可选流首 BOM `\xef\xbb\xbf`），由连续的顶层 XML 帧构成，支持任意位置拆分成 1 字节或任意长度分块传输：

### 1.1 临床推理注释帧（增量早吐）

```xml
<rationale stage="oar_review" author="physicist_a">
  鼻咽GTVnx 7000 cGy 计划复核：左腮腺平均受量接近限值，需控制颈段脊髓热点。
  <note ref="DVH-01">左腮腺 Dmean 2580 cGy</note>
</rationale>
```

- 属性值支持双引号或单引号包裹，支持标准 XML 实体（`&lt;`, `&gt;`, `&amp;`, `&quot;`, `&apos;`, `&#...;`, `&#x...;`）及反斜杠引号转义（`\"` / `\'`）。
- `<rationale>` 内合法文本片段在词法确认后即刻增量释放（`RATIONALE_DELTA`），闭合时输出 `RATIONALE_COMPLETE` 与精确起止字节/字符偏移。

### 1.2 剂量处方调用帧（整帧缓冲 + 超剂量早拦）

```xml
<dose_call id="DC-1001" action="SET_TARGET_DOSE" target="鼻咽GTVnx"
           dose_cgy="6,996" fractions="33" modality="VMAT"
           gantry_deg="180" reirradiation="false">
  <oar_check organ="脊髓" planned_cgy="4200" fractions="33" />
  <oar_check organ="左腮腺" planned_cgy="2600" fractions="33" />
  <beam id="ARC-1" mu="245.5" angle="181" />
</dose_call>
```

- `id`：处方指令编号，配合 `session_id` 生成默认幂等键。
- `action`：允许动作白名单，受当前协议版本约束（默认：`SET_TARGET_DOSE`, `BOOST_PTV`, `ADJUST_FRACTION`, `ADD_BEAM_ARC`, `HOLD_PLAN`）。
- `target`：靶区解剖名称（支持中文、拉丁字符、组合变音符等 UTF-8 序列）。
- `dose_cgy`：总处方剂量，支持十进制数值及千分位逗号格式（如 `6,996`、`6000.0`），内部统一使用 `Decimal` 精确换算。
- `fractions`：总分次数（正整数），受协议 `min_fractions..max_fractions` 及单次剂量上限限制。
- `modality`：放疗技术模式（如 `IMRT`, `VMAT`, `TOMO`, `SBRT`, `PROTON`）。
- `reirradiation`：可选布尔标志（`true`/`false`），启用再程放疗从严系数。
- 子元素 `<oar_check>`：记录该方案下各危及器官计划受量（`organ`, `planned_cgy`, 可选 `fractions`）。
- 子元素 `<beam>`：记录射野弧段与跳数（`id`, `mu`, `angle`）。

## 2. 临床安全与异常处置规则

1. **危及器官多规则冲突**：当同一解剖名称同时命中多条 OAR 规则（例如通用中枢神经区域规则 `5400 cGy` 与脊髓特异规则 `4500 cGy`，或再程放疗折扣上限）时，系统自动收集全部匹配规则并强制执行最低允许物理剂量与 EQD2 上限，同时在回执中列出冲突规则追踪记录。
2. **超剂量早期拦截**：任意靶区总剂量、单分次剂量、OAR 物理点剂量或 EQD2 超限时，系统立即拦截该 `<dose_call>`，返回 `INTERCEPTED_OVERDOSE` 回执并将其写入隔离舱，不写入核准照射计划表。
3. **非法嵌套与截断恢复**：嵌套深度超过 `max_nesting_depth`、出现非法子标签、标签闭错位或 EOF 截断半包时，当前受损帧写入隔离舱并附带原因码与偏移定位，状态机重同步到下一个合法帧标记继续解析。
4. **版本一致性**：协议版本切换或回滚时，未完结旧版会话进入 `FROZEN` 状态，后续块投递与提交均返回 `STALE_PROTOCOL_VERSION` 并隔离未闭半帧。

## 3. CLI 子命令契约

所有命令默认通过 `DATA_DIR` 环境变量或临时目录存放 SQLite WAL 文件，不会向源码目录写入运行期文件。

| 子命令 | 参数 | 输出契约 |
|---|---|---|
| `demo` | `[--data-dir PATH]` | 运行多患者、超剂量早拦、畸形重同步与协议回滚完整演示，输出含 `"ok": true` 的 JSON |
| `bench` | `[--items 600] [--chunk-size 13] [--data-dir PATH]` | 测量吞吐、P50/P95 时延与 `tracemalloc` 峰值内存，输出含 `"ok": true` 的 JSON |
| `fuzz` | `[--seed 42] [--iterations 40] [--data-dir PATH]` | 执行单字节/随机块/整包三态等价对拍与畸形流对抗测试，输出含 `"ok": true` 的 JSON |
| `serve` | `[--host 0.0.0.0] [--port 8000] [--data-dir PATH]` | 启动标准库 `ThreadingHTTPServer` HTTP API 服务 |

## 4. HTTP API 契约

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz` | 健康检查，返回服务名、WAL 模式状态与当前激活协议版本 |
| `GET /routes` | 返回全部已注册 HTTP 路由清单 |
| `GET /api/v1/protocols` | 查询全部已登记剂量协议版本及当前激活版本 |
| `POST /api/v1/protocols` | 发布新协议版本，或执行协议切换/回滚（支持乐观锁 `expected_lock_rev`） |
| `POST /api/v1/sessions` | 为指定患者放疗计划创建审方会话并锁定协议版本 |
| `POST /api/v1/sessions/{session_id}/chunks` | 增量喂入 UTF-8 文本或 Base64 字节分块（支持 `eof` 标志），返回早吐注释、核准计划与拦截回执 |
| `GET /api/v1/sessions/{session_id}` | 查询会话状态、消费水位、已核准处方及隔离记录 |
| `GET /api/v1/quarantine` | 分页或按会话查询隔离舱中的畸形帧、超剂量医嘱与冻结半帧 |
