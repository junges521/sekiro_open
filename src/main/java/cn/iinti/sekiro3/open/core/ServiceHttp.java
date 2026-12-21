package cn.iinti.sekiro3.open.core;

import cn.iinti.sekiro3.business.api.fastjson.JSONArray;
import cn.iinti.sekiro3.business.api.fastjson.JSONException;
import cn.iinti.sekiro3.business.api.fastjson.JSONObject;
import cn.iinti.sekiro3.business.api.fastjson.parser.Feature;
import cn.iinti.sekiro3.business.api.util.Constants;
import cn.iinti.sekiro3.open.Bootstrap;
import cn.iinti.sekiro3.business.netty.buffer.ByteBuf;
import cn.iinti.sekiro3.business.netty.buffer.Unpooled;
import cn.iinti.sekiro3.business.netty.channel.*;
import cn.iinti.sekiro3.business.netty.handler.codec.http.*;
import cn.iinti.sekiro3.business.netty.handler.codec.http.websocketx.WebSocketServerHandshaker;
import cn.iinti.sekiro3.business.netty.handler.codec.http.websocketx.WebSocketServerHandshakerFactory;
import cn.iinti.sekiro3.open.core.client.InvokeRecord;
import cn.iinti.sekiro3.open.core.client.NettyClient;
import cn.iinti.sekiro3.open.core.client.NettySekiroGroup;
import cn.iinti.sekiro3.open.core.client.OnlineClient;
import cn.iinti.sekiro3.open.core.monitor.BusinessStatsSnapshot;
import cn.iinti.sekiro3.open.core.monitor.ClientStatsSnapshot;
import cn.iinti.sekiro3.open.core.monitor.MonitorAuth;
import cn.iinti.sekiro3.open.core.monitor.RpcMonitor;
import cn.iinti.sekiro3.open.framework.trace.Recorder;
import cn.iinti.sekiro3.open.framework.safethread.ValueCallback;
import cn.iinti.sekiro3.open.handlers.SekiroMsgEncoders;
import cn.iinti.sekiro3.open.handlers.WsHeartbeatHandler;
import cn.iinti.sekiro3.open.utils.ContentType;
import cn.iinti.sekiro3.open.utils.DefaultHtmlHttpResponse;
import cn.iinti.sekiro3.open.utils.NettyUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.math.NumberUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class ServiceHttp extends SimpleChannelInboundHandler<FullHttpRequest> {
    private String urlPath;
    private ChannelHandlerContext ctx;
    private QueryStringDecoder queryStringDecoder;
    private Recorder recorder;

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest fullHttpRequest) throws Exception {
        this.recorder = Session.get(ctx.channel()).getRecorder();
        this.ctx = ctx;
        if (!fullHttpRequest.getDecoderResult().isSuccess()) {
            DefaultFullHttpResponse defaultFullHttpResponse = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST);
            NettyUtils.sendHttpResponse(ctx, fullHttpRequest, defaultFullHttpResponse);
            return;
        }

        queryStringDecoder = new QueryStringDecoder(fullHttpRequest.getUri());
        urlPath = queryStringDecoder.path();
        recorder.recordEvent("access uri: " + urlPath);
        String host = fullHttpRequest.headers().get(HttpHeaders.Names.HOST);
        if ("websocket".equalsIgnoreCase(fullHttpRequest.headers().get("Upgrade"))) {
            recorder.recordEvent(() -> "this is websocket request");
            handleWebsocketInit(fullHttpRequest);
        } else {
            handleHttpRequest(fullHttpRequest);
        }
    }

    private void handleWebsocketInit(FullHttpRequest req) {
        WebSocketServerHandshakerFactory wsFactory = new WebSocketServerHandshakerFactory(
                "ws://" + req.headers().get(HttpHeaders.Names.HOST) + urlPath, null, false, 1 << 25);
        WebSocketServerHandshaker handshaker = wsFactory.newHandshaker(req);
        if (handshaker == null) {
            WebSocketServerHandshakerFactory.sendUnsupportedVersionResponse(ctx.channel());
            return;
        }
        handshaker.handshake(ctx.channel(), req).addListener((ChannelFutureListener) future -> {
            if (!future.isSuccess()) {
                recorder.recordEvent("ws handle shark failed", future.cause());
                ctx.channel().close();
                return;
            }

            if (urlPath.equals("/business/register")
                    || urlPath.equals("/register")
                    || urlPath.equals("/business-demo/register")
            ) {
                doWsClientRegister(req, handshaker);
                return;
            }

            if (urlPath.equals("/business/invoke")) {
                NettyUtils.httpResponseText(ctx.channel(), HttpResponseStatus.BAD_REQUEST, "ws invoker not impl now");
            } else {
                NettyUtils.httpResponseText(ctx.channel(), HttpResponseStatus.BAD_REQUEST, "error websocket url:" + urlPath);
            }
        });


    }

    private void doWsClientRegister(FullHttpRequest req, WebSocketServerHandshaker handshaker) {
        Map<String, List<String>> parameters = queryStringDecoder.parameters();
        String group = NettyUtils.getParam(parameters, "group");
        String clientId = NettyUtils.getParam(parameters, "clientId");
        if (StringUtils.isAnyBlank(group, clientId)) {
            String errorMessage = "{group} or {clientId} can not be empty!! demo url: ws://127.0.0.1:"
                    + Bootstrap.getListenPort() + "/register?group=ws-group&clientId=testClient";
            ByteBuf byteBuf = Unpooled.wrappedBuffer(errorMessage.getBytes());
            DefaultFullHttpResponse defaultFullHttpResponse = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST, byteBuf);
            NettyUtils.sendHttpResponse(ctx, req, defaultFullHttpResponse);
            return;
        }
        ChannelPipeline pipeline = ctx.pipeline();
        NettyClient nettyClient = NettyClient.newWsNettyClient(ctx.channel(), group, clientId);
        pipeline.addLast(
                new WsHeartbeatHandler(recorder),
                new ServiceWsClient(nettyClient, handshaker)
        );
        pipeline.remove(this);
    }

    private void handleHttpRequest(FullHttpRequest req) {
        ChannelPipeline pipeline = ctx.pipeline();

        SekiroMsgEncoders.CommonRes2HttpEncoder commonRes2HttpEncoder = pipeline.get(SekiroMsgEncoders.CommonRes2HttpEncoder.class);
        if (commonRes2HttpEncoder == null) {
            pipeline.addLast(new SekiroMsgEncoders.CommonRes2HttpEncoder());
        }

        Channel channel = ctx.channel();
        HttpMethod method = req.getMethod();

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/dashboard", "/business-demo/dashboard")) {
            channel.writeAndFlush(buildDashboardResponse()).addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/dashboardLogin", "/business-demo/dashboardLogin")) {
            handleDashboardLogin(req, method, channel);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/dashboardLogout", "/business-demo/dashboardLogout")) {
            DefaultFullHttpResponse logoutRes = NettyUtils.buildJSONHttpResponse(CommonRes.success("ok"));
            logoutRes.headers().set(HttpHeaders.Names.SET_COOKIE, MonitorAuth.clearCookieValue());
            channel.writeAndFlush(logoutRes).addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/metrics", "/business-demo/metrics")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(RpcMonitor.get().metrics())))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/clients", "/business-demo/clients")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(collectOnlineClients())))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/deviceStats", "/business-demo/deviceStats")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(collectDeviceStats())))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/businessList", "/business-demo/businessList")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(collectBusinessStats())))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/businessSwitch", "/business-demo/businessSwitch")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            handleBusinessSwitch(req, method, channel);
            return;
        }

        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/rpcEvents", "/business-demo/rpcEvents")) {
            if (!dashboardAuthorized(req)) {
                return;
            }
            int limit = NumberUtils.toInt(NettyUtils.getParam(queryStringDecoder.parameters(), "limit"), 200);
            boolean failedOnly = BooleanUtils.toBoolean(NettyUtils.getParam(queryStringDecoder.parameters(), "failed"));
            String group = NettyUtils.getParam(queryStringDecoder.parameters(), "group");
            String action = NettyUtils.getParam(queryStringDecoder.parameters(), "action");
            String clientId = NettyUtils.getParam(queryStringDecoder.parameters(), "clientId");
            String search = NettyUtils.getParam(queryStringDecoder.parameters(), "search");
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(
                    RpcMonitor.get().events(limit, group, action, clientId, search, failedOnly, 0))))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }

        ContentType contentType = ContentType.from(req.headers().get("Content-Type"));
        if (contentType == null && !method.equals(HttpMethod.GET)) {
            //不识别的请求类型
            channel.writeAndFlush(DefaultHtmlHttpResponse.badRequest()).addListener(ChannelFutureListener.CLOSE);
            return;
        }
        if (contentType == null) {
            contentType = ContentType.from("application/x-www-form-urlencoded;charset=utf8");
        }
        //application/x-www-form-urlencoded
        //application/json
        if (!StringUtils.equalsAnyIgnoreCase(contentType.getMimeType(), "application/x-www-form-urlencoded", "application/json")) {
            String errorMessage = "sekiro framework only support contentType:application/x-www-form-urlencoded | application/json, now is: " + contentType.getMimeType();
            recorder.recordEvent(errorMessage);
            NettyUtils.httpResponseText(channel, HttpResponseStatus.BAD_REQUEST, errorMessage);
            return;
        }

        JSONObject requestJson = buildRequestJson(req, method, contentType);
        recorder.recordEvent(() -> "the sekiro invoke request: " + requestJson);
        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/invoke", "/business-demo/invoke")) {
            String businessId = StringUtils.trimToNull(requestJson.getString(RpcMonitor.BUSINESS_ID));
            if (!RpcMonitor.get().isBusinessEnabled(businessId)) {
                RpcMonitor.recordDenied(businessId);
                channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.failed(
                        CommonRes.statusDeny, "business_id " + businessId + " is disabled")))
                        .addListener(ChannelFutureListener.CLOSE);
                return;
            }
            InvokeRecord invokeRecord = new InvokeRecord(requestJson, ctx.channel(), HttpHeaders.isKeepAlive(req));

            NettySekiroGroup.accessAndAllocate(requestJson, value -> {
                if (!value.isSuccess()) {
                    invokeRecord.response(CommonRes.failed(value.e.getMessage()));
                } else {
                    value.v.forwardInvoke(invokeRecord);
                }
            });
            return;
        }
        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/groupList", "/business-demo/groupList")) {
            channel.writeAndFlush(CommonRes.success(NettySekiroGroup.groupList())).addListener(ChannelFutureListener.CLOSE);
            return;
        }
        if (StringUtils.equalsAnyIgnoreCase(urlPath, "/business/clientQueue", "/business-demo/clientQueue")) {
            String group = requestJson.getString(Constants.REVERSED_WORDS.GROUP);
            if (StringUtils.isBlank(group)) {
                channel.writeAndFlush(CommonRes.failed("the param {group} not presented")).addListener(ChannelFutureListener.CLOSE);
                return;
            }
            NettySekiroGroup.createOrGet(group)
                    .enabledQueue(value -> channel.writeAndFlush(
                            CommonRes.success(
                                    value.v.stream()
                                            .map(NettyClient::getClientId)
                                            .collect(Collectors.toList())
                            )).addListener(ChannelFutureListener.CLOSE));

            return;
        }

        channel.writeAndFlush(DefaultHtmlHttpResponse.notFound()).addListener(ChannelFutureListener.CLOSE);

    }

    private boolean dashboardAuthorized(FullHttpRequest req) {
        if (MonitorAuth.authorized(req)) {
            return true;
        }
        ctx.channel().writeAndFlush(NettyUtils.buildJSONHttpResponse(
                CommonRes.failed(CommonRes.statusNeedLogin, "dashboard login required")))
                .addListener(ChannelFutureListener.CLOSE);
        return false;
    }

    private void handleDashboardLogin(FullHttpRequest req, HttpMethod method, Channel channel) {
        JSONObject reqJson = new JSONObject(new LinkedHashMap<>());
        for (Map.Entry<String, List<String>> entry : queryStringDecoder.parameters().entrySet()) {
            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                continue;
            }
            reqJson.put(entry.getKey(), entry.getValue().get(0));
        }
        if (method.equals(HttpMethod.POST)) {
            String body = req.content().toString(StandardCharsets.UTF_8);
            try {
                JSONObject bodyJson = JSONObject.parseObject(body, Feature.OrderedField);
                if (bodyJson != null) {
                    reqJson.putAll(bodyJson);
                }
            } catch (JSONException ignored) {
                // keep query params only
            }
        }
        DefaultFullHttpResponse res;
        if (MonitorAuth.login(reqJson.getString("password"))) {
            res = NettyUtils.buildJSONHttpResponse(CommonRes.success(MonitorAuth.token()));
            res.headers().set(HttpHeaders.Names.SET_COOKIE, MonitorAuth.cookieValue());
        } else {
            res = NettyUtils.buildJSONHttpResponse(CommonRes.failed(CommonRes.statusNeedLogin, "wrong password"));
            res.setStatus(HttpResponseStatus.UNAUTHORIZED);
        }
        channel.writeAndFlush(res).addListener(ChannelFutureListener.CLOSE);
    }

    private List<OnlineClient> onlineClients() {
        List<String> groups = NettySekiroGroup.groupList();
        List<OnlineClient> result = Collections.synchronizedList(new ArrayList<>());
        if (groups.isEmpty()) {
            return result;
        }
        CountDownLatch latch = new CountDownLatch(groups.size());
        for (String group : groups) {
            NettySekiroGroup.createOrGet(group).onlineClients(value -> {
                if (value.isSuccess()) {
                    result.addAll(value.v);
                }
                latch.countDown();
            });
        }
        try {
            latch.await(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return result;
    }

    private List<JSONObject> collectOnlineClients() {
        List<JSONObject> result = new ArrayList<>();
        for (OnlineClient client : onlineClients()) {
            JSONObject item = new JSONObject(new LinkedHashMap<>());
            item.put("group", client.getGroup());
            item.put("clientId", client.getClientId());
            item.put("remote", client.getRemote());
            item.put("connectedAt", client.getConnectedAt());
            result.add(item);
        }
        return result;
    }

    /**
     * 设备调用情况：把在线连接信息与设备维度的调用统计合并，供控制台展示。
     */
    private JSONObject collectDeviceStats() {
        Map<String, OnlineClient> online = new HashMap<>();
        for (OnlineClient client : onlineClients()) {
            online.put(deviceKey(client.getGroup(), client.getClientId()), client);
        }

        List<DeviceRow> rows = new ArrayList<>();
        Set<String> merged = new HashSet<>();
        for (ClientStatsSnapshot snapshot : RpcMonitor.get().clientSnapshots()) {
            String key = deviceKey(snapshot.getGroup(), snapshot.getClientId());
            merged.add(key);
            OnlineClient client = online.get(key);

            JSONObject item = new JSONObject(new LinkedHashMap<>());
            item.put("group", snapshot.getGroup());
            item.put("clientId", snapshot.getClientId());
            item.put("started", snapshot.getStarted());
            item.put("success", snapshot.getSuccess());
            item.put("failed", snapshot.getFailed());
            item.put("risk", snapshot.getRisk());
            item.put("invalid", snapshot.getInvalid());
            item.put("running", snapshot.getRunning());
            item.put("avgMs", snapshot.getAvgMs());
            item.put("maxMs", snapshot.getMaxDuration());
            item.put("p95Ms", snapshot.getP95Ms());
            item.put("successRate", snapshot.getSuccessRate());
            item.put("responseBytes", snapshot.getResponseBytes());
            item.put("lastAt", snapshot.getLastAt());

            JSONArray actions = new JSONArray();
            for (ClientStatsSnapshot.ActionCount count : snapshot.getActions()) {
                JSONObject actionItem = new JSONObject(new LinkedHashMap<>());
                actionItem.put("action", count.getAction());
                actionItem.put("started", count.getStarted());
                actionItem.put("success", count.getSuccess());
                actionItem.put("failed", count.getFailed());
                actionItem.put("risk", count.getRisk());
                actionItem.put("invalid", count.getInvalid());
                actions.add(actionItem);
            }
            item.put("actions", actions);
            item.put("online", client != null);
            item.put("remote", client == null ? null : client.getRemote());
            item.put("connectedAt", client == null ? 0L : client.getConnectedAt());
            rows.add(new DeviceRow(item, client != null, snapshot.getStarted()));
        }

        // 在线但是还没有产生过调用的设备
        for (Map.Entry<String, OnlineClient> entry : online.entrySet()) {
            if (merged.contains(entry.getKey())) {
                continue;
            }
            OnlineClient client = entry.getValue();
            JSONObject item = new JSONObject(new LinkedHashMap<>());
            item.put("group", client.getGroup());
            item.put("clientId", client.getClientId());
            item.put("started", 0L);
            item.put("success", 0L);
            item.put("failed", 0L);
            item.put("risk", 0L);
            item.put("invalid", 0L);
            item.put("running", 0L);
            item.put("avgMs", 0D);
            item.put("maxMs", 0L);
            item.put("p95Ms", 0D);
            item.put("successRate", 0D);
            item.put("responseBytes", 0L);
            item.put("lastAt", 0L);
            item.put("actions", new JSONArray());
            item.put("online", true);
            item.put("remote", client.getRemote());
            item.put("connectedAt", client.getConnectedAt());
            rows.add(new DeviceRow(item, true, 0L));
        }

        // 在线设备优先，其次按调用量倒序
        rows.sort(Comparator.comparing((DeviceRow row) -> !row.online)
                .thenComparing(Comparator.comparingLong((DeviceRow row) -> row.started).reversed()));

        JSONArray devices = new JSONArray();
        for (DeviceRow row : rows) {
            devices.add(row.item);
        }

        JSONObject root = new JSONObject(new LinkedHashMap<>());
        root.put("devices", devices);
        root.put("updatedAt", System.currentTimeMillis());
        return root;
    }

    private static String deviceKey(String group, String clientId) {
        return group + "\u0000" + clientId;
    }

    /**
     * 业务维度调用统计 + 当前开关状态，供控制台展示与业务开关控制。
     */
    private List<JSONObject> collectBusinessStats() {
        List<JSONObject> result = new ArrayList<>();
        for (BusinessStatsSnapshot snapshot : RpcMonitor.get().businessSnapshots()) {
            JSONObject item = new JSONObject(new LinkedHashMap<>());
            item.put("businessId", snapshot.getBusinessId());
            item.put("started", snapshot.getStarted());
            item.put("success", snapshot.getSuccess());
            item.put("failed", snapshot.getFailed());
            item.put("risk", snapshot.getRisk());
            item.put("invalid", snapshot.getInvalid());
            item.put("denied", snapshot.getDenied());
            item.put("running", snapshot.getRunning());
            item.put("completed", snapshot.getCompleted());
            item.put("avgMs", snapshot.getAvgMs());
            item.put("maxMs", snapshot.getMaxDuration());
            item.put("p95Ms", snapshot.getP95Ms());
            item.put("successRate", snapshot.getSuccessRate());
            item.put("lastAt", snapshot.getLastAt());
            item.put("enabled", RpcMonitor.get().isBusinessEnabled(snapshot.getBusinessId()));
            result.add(item);
        }
        return result;
    }

    private void handleBusinessSwitch(FullHttpRequest req, HttpMethod method, Channel channel) {
        JSONObject params = new JSONObject(new LinkedHashMap<>());
        for (Map.Entry<String, List<String>> entry : queryStringDecoder.parameters().entrySet()) {
            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                continue;
            }
            params.put(entry.getKey(), entry.getValue().get(0));
        }
        if (method.equals(HttpMethod.POST)) {
            String body = req.content().toString(StandardCharsets.UTF_8);
            try {
                JSONObject bodyJson = JSONObject.parseObject(body, Feature.OrderedField);
                if (bodyJson != null) {
                    params.putAll(bodyJson);
                }
            } catch (JSONException ignored) {
                // keep query params only
            }
        }
        String businessId = StringUtils.trimToNull(params.getString(RpcMonitor.BUSINESS_ID));
        String enabled = params.getString("enabled");
        boolean enable;
        if ("true".equalsIgnoreCase(enabled)) {
            enable = true;
        } else if ("false".equalsIgnoreCase(enabled)) {
            enable = false;
        } else {
            channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(
                    CommonRes.failed("the param {business_id} and {enabled=true|false} are required")))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }
        RpcMonitor.get().setBusinessEnabled(businessId, enable);
        JSONObject result = new JSONObject(new LinkedHashMap<>());
        result.put("businessId", businessId);
        result.put("enabled", enable);
        channel.writeAndFlush(NettyUtils.buildJSONHttpResponse(CommonRes.success(result)))
                .addListener(ChannelFutureListener.CLOSE);
    }

    private static final class DeviceRow {
        private final JSONObject item;
        private final boolean online;
        private final long started;

        private DeviceRow(JSONObject item, boolean online, long started) {
            this.item = item;
            this.online = online;
            this.started = started;
        }
    }

    private DefaultFullHttpResponse buildDashboardResponse() {
        try (InputStream input = Bootstrap.class.getResourceAsStream("/dashboard.html")) {
            if (input == null) {
                throw new IOException("dashboard.html not found");
            }
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            byte[] buffer = new byte[8192];
            int length;
            while ((length = input.read(buffer)) >= 0) {
                output.write(buffer, 0, length);
            }
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1,
                    HttpResponseStatus.OK,
                    Unpooled.wrappedBuffer(output.toByteArray())
            );
            response.headers().set("Content-Type", "text/html;charset=utf8");
            response.headers().set("Cache-Control", "no-store");
            response.headers().set(HttpHeaders.Names.CONTENT_LENGTH, response.content().readableBytes());
            return response;
        } catch (IOException e) {
            return new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NOT_FOUND);
        }
    }

    private JSONObject buildRequestJson(FullHttpRequest req, HttpMethod method, ContentType contentType) {
        //now build request
        JSONObject requestJson = new JSONObject(Collections.synchronizedMap(new LinkedHashMap<>()));
        for (Map.Entry<String, List<String>> entry : queryStringDecoder.parameters().entrySet()) {
            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                continue;
            }
            requestJson.put(entry.getKey(), entry.getValue().get(0));
        }

        if (method.equals(HttpMethod.POST)) {
            String charset = contentType.getCharset();
            if (charset == null) {
                charset = StandardCharsets.UTF_8.name();
            }
            String postBody = req.content().toString(Charset.forName(charset));
            try {
                requestJson.putAll(JSONObject.parseObject(postBody, Feature.OrderedField));
            } catch (JSONException e) {
                for (Map.Entry<String, List<String>> entry : new QueryStringDecoder(postBody, false).parameters().entrySet()) {
                    if (entry.getValue() == null || entry.getValue().isEmpty()) {
                        continue;
                    }
                    requestJson.put(entry.getKey(), entry.getValue().get(0));
                }
            }
        }
        return requestJson;
    }


}
