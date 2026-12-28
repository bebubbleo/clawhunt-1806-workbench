# 骑手招聘平台 3/5：招聘工作台与业务服务（ClawHunt 1806 demo）

Python 标准库实现（`sqlite3` + `http.server`），无第三方依赖，全部合成数据。

## 启动

```bash
python3 app.py                 # 工作台 http://127.0.0.1:1806/ ，API 前缀 /api/v1
# 或 Docker
docker compose up --build      # 同样映射 1806 端口，数据卷持久化
```

环境变量：`PORT`（默认 1806）、`DB_PATH`（默认 `demo.db`）、
`OPERATOR_NAME` / `OPERATOR_ID`（页面水印，默认合成演示用户 张三/HR001）、
`WEBHOOK_SECRET`（默认 `demo-webhook-secret`）。

首次启动自动种子：3 个站点（南山/福田/龙岗）、各站点未来两天名额、6 名合成候选人。

## 测试 / 演示 / 压测（各一条命令）

```bash
python3 -m unittest discover -s tests -v   # 全部单测
python3 demo.py                            # 端到端演示（临时库、随机端口）
python3 stress_test.py                     # 50 并发 HTTP 抢最后 5 个名额
```

真实运行结果见 `VERIFICATION.md`。

## 功能对照

- **数据模型与 API**：候选人（契约字段 `id, name_token, phone_token, birth_ym, area_text,
  job_type, has_ebike, start_text, experience_text, health_cert, source_channel, station_id,
  status`）、线索、站点、名额、预约、面试日程；`/api/v1` 前缀，错误体 `{code, message}`。
  接口清单见 `openapi.yaml`。
- **状态机**：`new→collecting→complete→booked→interviewed→hired`，旁支 `rejected`（终态）、
  `manual`（转人工，可回到 collecting/complete/booked），`booked→complete`（取消预约回退）。
  非法流转返回 409 `ILLEGAL_TRANSITION`；单测枚举全部 64 个状态对。
- **线索导入**：`POST /api/v1/leads/import`（CSV），按 `phone_token` 去重（文件内 + 库内）。
  `sample_leads.csv` 为合成 100 条（含 15 条重复）。分配规则优先级：显式站点 >
  区域匹配站点 > 站点轮询；招聘专员始终轮询分配。
- **站点推荐**：`GET /api/v1/stations/recommend?lat=&lng=&date=` 按「有余量优先、距离升序、
  余量降序」排序，附可约时段与剩余名额（haversine 距离）。
- **预约/改约/取消**：`BEGIN IMMEDIATE` 事务内校验并扣减名额，并发不超卖；
  满额返回 409 `QUOTA_FULL`；改约到满额时段整体回滚；取消恢复名额且候选人回到 `complete`。
- **事件 outbox + Webhook**：状态变更/预约/导入/查看手机号均在同事务写 outbox 事件；
  `POST /api/v1/outbox/deliver` 投递，带 HMAC-SHA256 `X-Signature` 与 `X-Idempotency-Key`，
  失败保留 pending 重试（达上限转 failed）。接收端 mock 在 `POST /webhook/mock-receiver`：
  验签 + 按幂等键去重，重复投递不重复处理。
- **工作台页面**（服务端渲染）：`/` 候选人列表（手机号默认掩码、状态/关键词筛选）、
  `/candidates/{id}` 详情（字段可改且逐项留痕、资格初筛建议、确认面试/转人工/标记不合适
  必须填理由否则拒绝、查看完整手机号必须填理由、经保险箱 mock detokenize 仅显示一次并留痕）、
  `/interviews` 面试日程、`/stations` 站点名额管理（新增/调整名额，不得低于已约数）。
  所有页面带个人水印「姓名 · 工号 · 日期」。

## 文件

| 文件 | 说明 |
|---|---|
| `app.py` | 全部业务逻辑 + HTTP 服务 + 工作台页面 |
| `tests/test_app.py` | unittest（状态对全枚举、去重、并发、webhook、HTTP 端到端） |
| `demo.py` / `stress_test.py` | 端到端演示 / 50 并发压测 |
| `sample_leads.csv` | 合成 100 条线索（含 15 条 phone_token 重复） |
| `openapi.yaml` | OpenAPI 3 文档 |
| `Dockerfile` / `docker-compose.yml` | 容器启动 |
| `VERIFICATION.md` | 真实运行记录 |
