# Sekiro

<div align="center">

[English](./README.md) | [中文](./README.zh-CN.md)

</div>

SEKIRO is a multi-language, distributed, network topology-independent service publishing platform.

By writing handlers in various programming languages, functionalities can be published to a central API marketplace,

and business systems can utilize the capabilities of remote nodes through RPC (Remote Procedure Call).

Sample code for various languages: [https://github.com/yint-tech/sekiro-samples](https://github.com/yint-tech/sekiro-samples)

## Sekiro is an RPC Framework

Sekiro primarily supports multi-node program invocation, so it belongs to the RPC (Remote Procedure Call) framework category, offering: API management, authentication, distribution, load balancing, and cross-language support.

## Sekiro is Not a Conventional RPC Framework

Typically, in backend microservices, RPC frameworks are mainly used to decompose complex business modules and enhance single-machine performance bottlenecks through multi-node clusters. They are generally business machine groups within a single data center calling other business machine groups. Dubbo, Spring Cloud, and gRPC are representative RPC solutions currently available in the market, and they are all world-class projects. However, Sekiro is not a solution designed for such conventional RPC capability scenarios.

Sekiro's main functionality is: **exposing capabilities from restricted context environments**. Service providers run in a restricted environment, making it inconvenient to transfer these services as regular algorithms to internal services, while our business needs to utilize these capabilities from restricted environments.

* **Encryption algorithm**: Running in a client program, the service needs to use it but hasn't completed the algorithm's reverse engineering. You can inject code into this client through Sekiro and then publish the algorithm's API.
* **Restricted data**: Due to permission restrictions, data is only allowed to be used within an organization's intranet (checked by organization source IP), but we want to call it from external services. You can write a Sekiro client within the organization's intranet to implement API publishing.
* **App/Terminal programs**: Have capabilities for C-end customers, but we want B-end business to use these capabilities. Connect through Sekiro, forward B-end parameters to the app, and use the app to proxy call capabilities (this is what the crawler industry calls RPC crawling).
* **Service capability protection**: A service provider has a capability that needs to be used by others but doesn't want to deliver the code or leak the service's corresponding machine information (IP address, etc.). They can publish the service through Sekiro. Others can only use the capability through Sekiro without understanding any details of this capability.
* **Complex computing environments**: An algorithm requires a complex computing environment and cannot be easily deployed in external services. You can use Sekiro to host the API in an available environment and then export it externally.

## Core Workflow

1. There exists a central server: the Sekiro central service, which requires a server-side component that can be connected by both consumers and providers.
2. There are clients in multiple languages (Java, JavaScript, Python, etc.), and these languages have implemented communication with the Sekiro central server and API wrapping.
3. Users write handlers in their respective languages using the Sekiro client API to accept parameters and complete forwarding calls to real capabilities, connecting the Sekiro service with local environment services.
4. External users call the Sekiro central service API, which is forwarded by the Sekiro service to the corresponding client handler. After obtaining the call result, it returns to the user through the original link.

## Build Tutorial

* Install Java
* Install Maven
* On Linux/Mac, execute the script: `build_demo_server.sh` to get the output file `target/sekiro-open-demo.zip`
* Run the script: `bin/sekiro.sh` or `bin/sekiro.bat`

## Console and Call Monitoring

Open `http://127.0.0.1:5612/business/dashboard` for a login-protected console with:

* Online client list (group, clientId, remote address, connect time, connected duration)
* Device call statistics: per-device call count, success/failure, success rate, average latency, P95, last call time, top actions
* Business statistics: when callers pass a `business_id` parameter, calls are aggregated per business with a one-click enable/disable switch
* Per-action metrics: success/failure counts, average latency, P95, max latency
* Recent calls with full request/response previews; click a device row to filter calls by that device

The default dashboard password is `xhs2026`. Override it with the environment variable `SEKIRO_DASHBOARD_PASSWORD` or the system property `-Dsekiro.dashboard.password=...`.

The JSON APIs (cookie auth required) are:

* `GET /business/metrics`: aggregate action metrics
* `GET /business/deviceStats`: per-device call statistics (online state, call count, success rate, latency, traffic, top actions)
* `GET /business/businessList`: per-business call statistics with enable/disable state
* `POST /business/businessSwitch` with `{"business_id": "xxx", "enabled": false}`: business call switch
* `GET /business/rpcEvents`: recent call events and response previews, supporting `group`, `action`, `clientId`, `search`, `failed`, `limit`
* `GET /business/clients`: online client list
* `POST /business/dashboardLogin` with `{"password": "..."}`: login and issue the auth cookie
* `GET /business/dashboardLogout`: logout and clear the cookie

Any HTTP path other than the sekiro protocol paths (invoke / register / console endpoints) returns 404 and is never forwarded to an external site; visiting `/` redirects to the console.

## Business switch (business_id)

`/business/invoke` accepts an optional `business_id` parameter (any business identifier). The console aggregates calls per business, and the "Business stats" panel can disable/enable a business.

* When disabled, calls with that `business_id` are rejected immediately with `{"status":-6,"message":"business_id xxx is disabled"}` and never forwarded to a device; rejected calls are counted in the "denied" column
* Calls without a `business_id` are not affected by the switch
* Switch state is kept in memory; all businesses are re-enabled after a restart

## Call outcome classification

Every call is classified into one of four outcomes (used by the top metrics, action stats, device stats and the call list):

* **Success (valid success)**: `status = 0` AND business result `ok = true` AND `risked = false`
* **Risk**: the device reports `risked = true`; when the device does not report `risked`, a keyword/regex risk rule hit also counts
* **Invalid success**: `status = 0` but the valid-success conditions are not met — the business result has no `ok` field, or `ok` is not true, and no risk hit
* **Failed**: `status != 0`, or transport-level failures such as timeout, no device, upstream disconnect

Success rate = success / (success + failed + risk + invalid).

Where `ok` and `risked` are read from: devices usually serialize the business result as JSON into the response `data` field (`{"status":0,"data":"{\"ok\":true,\"risked\":false,...}"}`), so they are read from the business JSON inside `data` first, falling back to the top level of the response.

The check is **strict**: a non-JSON response, or a business result without an `ok` field, is recorded as "invalid success".

## Risk-control detection

The console inspects the **returned content** to decide whether the call was intercepted by risk control. A risk hit is recorded as "risk" and counted neither as success nor as failure.

* A device reporting `risked = true` in its business result is classified as risk directly (`device:risked`)
* Only when the device does not report `risked` do the keyword/regex rules below apply
* Keywords (case-insensitive substring): system property `-Dsekiro.risk.keywords` or environment variable `SEKIRO_RISK_KEYWORDS`, comma separated. Without configuration a built-in default list is used (risk control, captcha, too many requests, rate limit, access denied, etc.)
* Regex (case-insensitive): system property `-Dsekiro.risk.regex` or environment variable `SEKIRO_RISK_REGEX`, comma separated
* An explicitly empty value disables the corresponding rule; configured keywords **replace** the built-in defaults

The matched rule (`device:risked`, `keyword:xxx` or `regex:xxx`) is shown in the call detail metadata, and `GET /business/metrics` exposes the active rules in its `riskRules` field.

Build and run the Docker image:

```bash
docker build -t sekiro-open .
docker run -d --name sekiro-open -p 5612:5612 -v "$PWD/logs:/app/logs" sekiro-open
```

Set `SEKIRO_DASHBOARD_PASSWORD` in the container environment to change the dashboard password.

Default invocations are randomized across online clients. `bind_client` and `invoke_key` keep their directed and consistent-routing semantics.
