# Sekiro

<div align="center">

[English](./README.md) | [中文](./README.zh-CN.md)

</div>

SEKIRO是一个多语言的、分布式、网络拓扑无关的服务发布平台，

通过书写各自语言的handler将功能发布到中心API市场，

业务系统通过RPC的方式使用远端节点的能力。

各语言样例代码： [https://github.com/yint-tech/sekiro-samples](https://github.com/yint-tech/sekiro-samples)

## Sekiro是一个RPC框架

sekiro主要支持多节点的程序调用，所以他归属于RPC（Remote Procedure Call）框架：API管理、鉴权、分布式、负载均衡、跨语言

## Sekiro不是常规意义的RPC框架

通常情况下，在后端微服务下RPC框架主要用于拆分复杂业务模块，以及多节点集群提升单机性能瓶颈的能力。他们一般是单个机房下业务机器组，调用其他业务机器组。
Dubbo、springCloud、grpc便是目前市面上具有代表性的RPC解决方案，并且他们都是世界顶级的项目。然而Sekiro并不是解决这种常规RPC能力场景的方案。

Sekiro主要提供的功能是： 受限上下文环境下的功能外放，服务提供者（provider）运行在一个受限环境中，导致这个服务不能作为一个普通的算法方便的转移到内部服务，而此时我们的业务又希望可以使用这种受限环境下的功能。

* 一个加密算法，运行在客户端程序中，服务需要使用它但是没有完成这个算法的破译，可以通过sekiro注入代码到这个客户端，然后发布算法的API
* 一份数据，由于权限限制，仅允许在机构内网使用（机构来源ip检查），但是我们希望在外部服务调用。可以在机构内网书写sekiro客户端，实现API发布
* app（或者终端）程序，存在给C端客人使用的能力，但是我们希望在B端业务能够使用这个能力，那么通过Sekiro连接他，B端参数转发到app中，使用app代理调用能力：（这就是爬虫行业所谓的RPC爬虫）
* 服务提供者有一个能力需要给其他人使用，但是不希望交付代码，以及不希望泄漏这个服务对应的机器（IP地址等），那么可以通过sekiro发布服务。其他人只能通过sekiro使用能力，而无法了解这个能力的任何细节。
* 一个算法，需要复杂的计算环境，无法在外部服务轻松部署，那么可以使用Sekiro，将API寄身在可用环境上，然后export到外部

## 核心流程

1. 存在一个中心服务器：sekiro中心服务，他需要服务器端，可以被consumer和provider连接
2. 存在多种语言的客户端，java、js、python等，并且使用这些语言实现了和sekiro中心服务器的通信和API包装
3. 用户在各自语言中，使用sekiro客户端API编写handler，用于接受参数并且完成到真实能力的转发调用，连接sekiro服务和本地环境服务
4. 外部用户调用sekiro中心服务API，被sekiro服务转发到对应的客户端handler，获得调用结果后，原链路返回给用户

## 构建教程

* 安装Java
* 安装maven
* Linux/mac下，执行脚本：`build_demo_server.sh`，得到文件 `target/sekiro-open-demo.zip` 即为产出文件
* 运行脚本：`bin/sekiro.sh` 或 `bin/sekiro.bat`

## 控制台与调用观测

访问 `http://127.0.0.1:5612/business/dashboard` 打开控制台（需要登录），支持：

* 在线客户端列表（group、clientId、来源地址、上线时间、已连接时长）
* 设备调用情况：每台设备的调用量、成功/失败、成功率、平均耗时、P95、最近调用时间、常用 action
* 业务统计：调用方携带 `business_id` 参数时按业务聚合，支持一键停用/启用业务调用
* Action 统计：每个 action 的成功/失败次数、平均耗时、P95、最大耗时
* 最近调用记录与完整的请求/返回内容，点击设备行可以只看该设备的调用

默认访问密码为 `xhs2026`，可通过环境变量 `SEKIRO_DASHBOARD_PASSWORD` 或系统属性 `-Dsekiro.dashboard.password=...` 覆盖。

观测接口（需要登录 Cookie）：

* `GET /business/metrics`：action 汇总统计
* `GET /business/deviceStats`：设备维度调用统计（在线状态、调用量、成功率、耗时、流量、常用 action）
* `GET /business/businessList`：业务维度调用统计与启停状态
* `POST /business/businessSwitch`，请求体 `{"business_id": "xxx", "enabled": false}`：业务调用开关
* `GET /business/rpcEvents`：最近调用事件和响应预览，支持 `group`、`action`、`clientId`、`search`、`failed`、`limit` 参数
* `GET /business/clients`：在线客户端列表
* `POST /business/dashboardLogin`，请求体 `{"password": "..."}`：登录并下发访问 Cookie
* `GET /business/dashboardLogout`：退出登录并清除 Cookie

除 sekiro 协议路径（invoke / register / 控制台相关接口）外，其他 HTTP 路径一律返回 404，不会转发到任何外部站点；访问根路径 `/` 会直接跳转到控制台。

## 业务开关（business_id）

调用 `/business/invoke` 时可携带可选参数 `business_id`（任意业务标识），控制台会按业务维度统计调用情况；在「业务统计」面板可以停用/启用某个业务。

* 停用后，该 `business_id` 的调用会被直接拒绝，返回 `{"status":-6,"message":"business_id xxx is disabled"}`，不会转发到设备，拦截次数记录在「拒绝」列
* 没有携带 `business_id` 的调用不受开关影响
* 开关状态保存在内存中，服务重启后所有业务恢复启用

## 调用结果判定

一次调用会被归为四类之一（顶部指标、Action 统计、设备调用情况、调用记录都按此统计）：

* **成功（有效成功）**：同时满足 `status = 0` + 业务结果 `ok = true` + `risked = false`
* **风控**：设备上报 `risked = true`；设备没有上报 `risked` 时，返回内容命中风控关键字/正则也算风控
* **无效成功**：`status = 0` 但不满足有效成功条件——业务结果里没有 `ok` 字段，或 `ok` 不为 true，且未命中风控
* **失败**：`status != 0`，或超时、无设备、上游断连等传输层失败

成功率 = 成功 /（成功 + 失败 + 风控 + 无效成功）。

`ok` 与 `risked` 的取值位置：设备一般把业务结果序列化成 JSON 放在响应的 `data` 字段里（形如 `{"status":0,"data":"{\"ok\":true,\"risked\":false,...}"}`），因此优先从 `data` 的业务 JSON 中读取，取不到再回退到响应顶层。

判定是**严格**的：响应不是 JSON、或者业务结果里没有 `ok` 字段，一律记为「无效成功」。

## 风控判定

控制台会根据**调用返回的内容**判断本次调用是否被目标侧风控拦截，命中记为「风控」，不计入成功，也不计入失败。

* 设备在业务结果里上报 `risked = true` 时直接判定为风控（`device:risked`）
* 设备没有上报 `risked` 时，才用下面的关键字/正则规则兜底
* 关键字（忽略大小写的子串匹配）：系统属性 `-Dsekiro.risk.keywords` 或环境变量 `SEKIRO_RISK_KEYWORDS`，英文逗号分隔。未配置时使用内置默认关键字（风控、人机验证、安全验证、访问过于频繁、账号异常、captcha、rate limit、access denied 等，共 25 个）
* 正则（忽略大小写）：系统属性 `-Dsekiro.risk.regex` 或环境变量 `SEKIRO_RISK_REGEX`，英文逗号分隔
* 显式配置为空字符串表示关闭对应规则；配置了关键字时将**替换**内置默认值

命中记录会在调用详情的元数据里给出具体规则（`device:risked`、`keyword:xxx` 或 `regex:xxx`），`GET /business/metrics` 的 `riskRules` 字段会返回当前生效的规则。

构建并运行 Docker 镜像：

```bash
docker build -t sekiro-open .
docker run -d --name sekiro-open -p 5612:5612 -v "$PWD/logs:/app/logs" sekiro-open
```

容器内可通过环境变量 `SEKIRO_DASHBOARD_PASSWORD` 修改控制台密码。

默认调用在所有在线 client 中随机分配；`bind_client` 和 `invoke_key` 的定向/一致性路由语义保持不变。
