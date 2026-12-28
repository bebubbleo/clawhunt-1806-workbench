# VERIFICATION — ClawHunt 1806 demo 真实运行记录

运行环境：Python 3.12.3，2026-12-28（本机实测，非估算）。全部合成数据。

## 1. 单元测试（一条命令全绿）

```bash
python3 -m unittest discover -s tests -v
```

真实输出（节选关键行，12 个测试全部 ok）：

```
test_book_cancel_reschedule_and_full ... ok
test_concurrency_50_for_last_5 ... ok
test_quota_capacity_floor ... ok
test_recommend_sorted_by_distance_and_remaining ... ok
test_actions_require_reason ... ok
test_contract_fields_masked_and_reveal_once ... ok
test_patch_audit_and_prescreen ... ok
test_workbench_pages_and_api_e2e ... ok
test_csv_100_dedup_and_allocation_rules ... ok
test_all_state_pairs ... ok
test_happy_path_and_terminal ... ok
test_outbox_retry_hmac_and_idempotent_receiver ... ok
----------------------------------------------------------------------
Ran 12 tests in 1.482s
OK
[concurrency] attempts=50 success=5 quota_full=45
[import] total=100 inserted=85 duplicates=15 rules={'area_match': 34, 'round_robin': 34, 'explicit_station': 17}
[state-pairs] total=64 allowed=20 rejected=44
```

覆盖要点：

- 状态机：8 个状态全部 64 个状态对逐一枚举，合法 20 条流转成功、非法 44 条全部被
  `ILLEGAL_TRANSITION` 拒绝。
- 去重：合成 CSV 100 条（85 个唯一 `phone_token` + 15 条重复）→ inserted=85、
  duplicates=15；再次导入同一文件 inserted=0、duplicates=100。
- 分配：explicit_station=17、area_match=34、round_robin=34，三种规则均实际生效，
  轮询站点确实轮换，招聘专员轮询分配。
- Webhook：本地 mock 接收端首次返回 500 → 事件保留 pending 且 attempts=1；
  再次投递成功 delivered；重复投递已处理事件返回 duplicate 且 handler 不重复执行；
  错误 HMAC 签名被 `BAD_SIGNATURE` 拒绝。
- 工作台：列表手机号掩码（如 `138****4453`）、水印「张三 · HR001 · 2026-12-28」、
  无理由操作返回 400 `{code: REASON_REQUIRED, message: ...}`，均在 HTTP 端到端用例中断言。

## 2. 并发压测（HTTP，50 抢最后 5 个名额）

```bash
python3 stress_test.py
# {"attempts": 50, "capacity": 5, "success_201": 5, "quota_full_409": 45, "booked_count": 5}
# exit code 0（连跑两次结果一致）
```

恰好 5 个成功、45 个 409 `QUOTA_FULL`、库内 `booked_count=5`，无超卖。
注：首版压测曾出现连接重置（`ThreadingHTTPServer` 默认 listen backlog=5），
已将 `request_queue_size` 提升至 128 后复测通过。

## 3. 端到端演示

```bash
python3 demo.py
```

真实输出：

```
1. CSV import: {'total': 100, 'inserted': 85, 'duplicates': 15, 'allocation_rules': {'area_match': 34, 'round_robin': 34, 'explicit_station': 17}}
2. first candidate (masked): tok_name_demo1 138****4453
3. status -> complete
4. recommended: 南山站 0.0 km, remaining 10 [{'quota_id': 1, 'slot_time': '09:00', 'remaining': 5}, {'quota_id': 2, 'slot_time': '14:00', 'remaining': 5}]
5. booked: 2026-12-29 09:00 at 南山站
6. interview confirmed, status -> interviewed
7. webhook outbox delivered to mock receiver: {'delivered': 95, 'failed_or_retrying': 0}
8. pending events left: 0
```

## 4. 真实服务冒烟

```bash
PORT=18099 DB_PATH=/tmp/1806-smoke.db python3 app.py &
curl http://127.0.0.1:18099/api/v1/health            # {"status": "ok"}
curl "http://127.0.0.1:18099/api/v1/stations/recommend?lat=22.533&lng=113.930"
# 首位南山站 distance_km=0.0 remaining=10 slots 09:00/14:00 各余 5
curl http://127.0.0.1:18099/                        # 含水印与掩码手机号，HTTP 200
curl -o /dev/null -w "%{http_code}" .../interviews  # 200
curl -o /dev/null -w "%{http_code}" .../stations    # 200
```

## 5. 未验证项（如实说明）

- 本机无 Docker，`Dockerfile` / `docker-compose.yml` 未实际构建运行，仅按
  `python:3.12-slim` 标准写法提供；本地 `python3 app.py` 路径已实测。
- 保险箱为 mock：token→合成手机号的本地映射表；查看完整手机号需填理由、留痕、
  响应 `no-store` 且候选人视图永不包含明文。
