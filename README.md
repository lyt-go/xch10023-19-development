# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 消费进度待补查询

`消费进度` 只登记最后序号，不能据此判断某个节点全部完成。按节点和连续编号区间查积压、领取待补区间凭证：

```sh
# 生成演练台账：C19 的 51/53/55 未结项，52/54/56 已有回执，最后序号记为 56
curl -X POST http://127.0.0.1:8000/api/dispatch/demo/c19

# 按区间签发凭证（也接受 GET，参数同名）
curl -X POST http://127.0.0.1:8000/api/dispatch/backlog/query \
  -H 'Content-Type: application/json' \
  -d '{"node":"C19","start":51,"end":56,"size":2,"page":1}'

# 用凭证续读：after 取上一页 boundary.after_key，只按凭证结构翻页
curl 'http://127.0.0.1:8000/api/dispatch/backlog/query/<voucher>?after=53&size=2'
# 追溯某编号为何还在旧清单（含登记、领取、回执事件与结项时刻）
curl 'http://127.0.0.1:8000/api/dispatch/backlog/query/<voucher>/trace/53'
# 拿凭证对区间内仍可补发的编号核准重放（已结项、正在执行、无原投递、已核准过的都拒绝）
curl -X POST http://127.0.0.1:8000/api/dispatch/replay/approvals \
  -H 'Content-Type: application/json' \
  -d '{"voucher":"<voucher>","sequence":51,"reason":"原租约过期"}'
```

- 查询结果按 `未发出 / 正在执行 / 已有回执` 区分状态，只有无回执的编号才算待补。
- 区间内发现但台账没有投递记录的编号，先 `POST /api/dispatch/backlog/expectations`（`node`、`sequence`）登记待补，才会进入凭证；没登记的空号不会凭空算作待补。
- 凭证冻结签发时刻的待补编号与状态；迟到回执不会把编号从后续页挤掉，也不会让它在两页重复。
- 重放核准只针对凭证区间内、仍无回执且有原投递的编号；已结项的编号不会获批再次派发，同一编号只能核准一次。

