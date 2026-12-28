# Relay Gateway

基于 FastAPI、HTTPX 和 SQLAlchemy 的异步大模型 API 网关。参考 [LiteLLM](https://github.com/BerriAI/litellm) 的统一入口与多部署路由，独立实现 OpenAI Chat Completions 常用请求、流式转发、故障转移与配额审计。

[路由对照实验与复现方法](BENCHMARK.md) · [720 条原始耗时样本](comparison.json) · [配置示例](config.example.json)

![本地模拟调用的管理页面](dashboard.png)

## 运行演示

Windows PowerShell，Python 3.12。本工作区已安装依赖，可以直接执行最后一行。Linux 可使用 python3.12 -m venv .venv 并将后续解释器替换为 .venv/bin/python。

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m uvicorn gateway:build --factory --host 127.0.0.1 --port 8000
```

打开 [监控后台](http://127.0.0.1:8000/admin)，输入 demo-admin。另开 PowerShell 7 终端发起请求，等待 5 秒查看变化。默认只在进程内回显，固定模拟用量为输入 5、输出 3 个 Token。演示密钥仅供本机使用。

```powershell
$headers = @{Authorization='Bearer demo-key'}
$body = @{model='chat';messages=@(@{role='user';content='hello'})}
$url = 'http://127.0.0.1:8000/v1/chat/completions'
$r = Invoke-RestMethod $url -Method Post -Headers $headers -Body ($body | ConvertTo-Json -Depth 5) -ContentType application/json
$r.choices[0].message.content
$body.stream = $true
$body.stream_options = @{include_usage=$true}
$body | ConvertTo-Json -Compress -Depth 5 | curl.exe -N $url -H 'Authorization: Bearer demo-key' -H 'Content-Type: application/json' --data-binary '@-'
(Invoke-WebRequest http://127.0.0.1:8000/metrics -Headers @{Authorization='Bearer demo-admin'}).Content
```

## 请求如何处理

1. GET /health 提供进程状态及 demo 标记。GET /v1/models 和 POST /v1/chat/completions 需要业务 Bearer 密钥。GET /admin 只提供静态页面，/admin/stats 和 /metrics 需要独立管理员密钥。
2. policy.py 按密钥分配令牌桶，容量为 RPM，每秒补充 RPM/60。可选 Redis 使用服务器时间与 WATCH 事务，竞争重试耗尽或服务异常时返回 503。
3. ledger.py 以密钥摘要和 UTC 日期做联合主键，条件 UPSERT 和 pending 审计记录在同一事务提交。每日限额按准入计数，后续失败不退还，内部重试只扣一次。未通过准入的请求不进入调用列表。
4. routing.py 默认平滑加权轮询，可选按在途请求数与权重之比选路。连接失败、连接超时、408、429、5xx 触发 10 秒熔断，期满仅允许一个探测请求。每次最多尝试三个不同节点。调度和熔断状态为进程内数据。
5. gateway.py 返回 X-Request-ID，成功时附带 X-Relay-Node、X-Relay-Attempts。读取错误不重放。SSE 支持单行 JSON data 和 [DONE]，上游中断发送错误事件，首包前客户端断开也释放占用。
6. 后台展示最近 100 次已准入调用。日志不存提示词或原始密钥，Token 和美元费用依赖上游 usage，缺失时显示空值。响应结束后更新日志，异常退出可能保留 pending。Prometheus 指标重启归零。

## 配置

|环境变量|用途与默认值|
|---|---|
|RELAY_CONFIG|不设置则启用本地模拟。真实模式指向 local.json|
|GATEWAY_KEYS|英文逗号分隔的业务密钥，真实模式必填|
|ADMIN_KEY|独立监控密钥，真实模式未设置则禁止访问监控数据|
|RPM / DAILY_LIMIT|每密钥每分钟补充量 60，每日准入上限 10000|
|ROUTING|设置为 adaptive 开启动态路由，其他值使用轮询|
|REDIS_URL|留空时使用本地令牌桶|
|DATABASE_URL|默认 sqlite+aiosqlite:///relay.db，PostgreSQL 使用 postgresql+asyncpg:// 用户连接串，示例见 compose.yaml|

复制 config.example.json 为 local.json，替换完整 HTTPS 聊天端点、模型名、每百万 Token 的美元单价。为每个 key_env 注入对应的上游密钥。同一别名下的节点都可能收到请求，请只组合允许共享数据的供应商。设置环境变量后重启，检查 /health 的 demo 为 false。真实调用可能产生费用，故障转移不能保证上游只计费一次。

使用 docker compose up --build 可启动本地演示配置，包含 Redis 和 PostgreSQL。示例密码公开，仅用于本地隔离开发。当前没有生产迁移工具、日志自动清理或多进程统一调度，部署到公网前需另行配置访问控制、TLS 及资源限制。

## 测试与证据

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe bench.py
.\.venv\Scripts\python.exe compare.py
```

本机 19 项通过，1 项因无真实 PostgreSQL 和 Redis 跳过。为专用测试服务设置 TEST_POSTGRES 和 TEST_REDIS 即可启用，详见 .github/workflows/tests.yml。浏览器测试需要本地 Chrome 和 Node Playwright，执行 node ui-smoke.cjs 会启动临时回环服务并更新截图。

真实上游单次验证通过。设置 OPENAI_BASE_URL、OPENAI_API_KEY、LLM_MODEL 后运行 python live_check.py 会向配置的供应商发送一条合成消息，可能产生费用。SiliconFlow 的 Qwen/Qwen2.5-7B-Instruct 实测 HTTP 200，返回 OK，共 37 Token。CI 不使用真实密钥。服务集成与 Docker Compose 构建、重启及持久化检查见 [Actions](https://github.com/ciallo8/relay-gateway/actions)。性能数字只适用于 [实验记录](BENCHMARK.md) 中的工作负载。
