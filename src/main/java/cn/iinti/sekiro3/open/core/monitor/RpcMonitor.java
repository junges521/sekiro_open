package cn.iinti.sekiro3.open.core.monitor;

import cn.iinti.sekiro3.business.api.fastjson.JSONArray;
import cn.iinti.sekiro3.business.api.fastjson.JSONObject;
import cn.iinti.sekiro3.business.api.core.SekiroFastJson;
import cn.iinti.sekiro3.business.api.protocol.SekiroPacket;
import cn.iinti.sekiro3.business.api.util.Constants;
import cn.iinti.sekiro3.business.netty.channel.Channel;
import cn.iinti.sekiro3.open.handlers.SekiroMsgEncoders;
import cn.iinti.sekiro3.open.core.ServiceSekiroInvoker;
import cn.iinti.sekiro3.open.utils.ContentType;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public final class RpcMonitor {
    private static final int MAX_EVENTS = 300;
    private static final int MAX_PREVIEW = 8 * 1024;

    private static final RpcMonitor INSTANCE = new RpcMonitor();

    private final AtomicLong idGenerator = new AtomicLong();
    private final AtomicLong totalStarted = new AtomicLong();
    private final AtomicLong totalSuccess = new AtomicLong();
    private final AtomicLong totalFailed = new AtomicLong();
    private final AtomicLong totalRisk = new AtomicLong();
    private final AtomicLong totalInvalid = new AtomicLong();
    private final AtomicInteger running = new AtomicInteger();
    private final ConcurrentSkipListMap<String, ActionStats> actions = new ConcurrentSkipListMap<>();
    private final ConcurrentSkipListMap<String, ClientStats> clients = new ConcurrentSkipListMap<>();
    private final Deque<RpcCallEvent> recentEvents = new ConcurrentLinkedDeque<>();

    private RpcMonitor() {
    }

    public static RpcMonitor get() {
        return INSTANCE;
    }

    public static RpcCallEvent start(JSONObject request, Channel requestChannel) {
        String group = StringUtils.defaultIfBlank(request.getString(Constants.REVERSED_WORDS.GROUP), "unknown");
        String action = StringUtils.defaultIfBlank(request.getString(Constants.REVERSED_WORDS.ACTION), "unknown");
        String requestPreview = truncate(request.toJSONString());
        RpcCallEvent event = new RpcCallEvent(
                INSTANCE.idGenerator.incrementAndGet(),
                System.currentTimeMillis(),
                resolveSource(requestChannel),
                group,
                action,
                requestPreview
        );

        String statsKey = group + "\u0000" + action;
        ActionStats stats = INSTANCE.actions.computeIfAbsent(statsKey, key -> new ActionStats(group, action));
        stats.start();
        INSTANCE.totalStarted.incrementAndGet();
        INSTANCE.running.incrementAndGet();
        INSTANCE.appendEvent(event);
        return event;
    }

    public static void setClient(RpcCallEvent event, String clientId) {
        if (event == null || StringUtils.isBlank(clientId)) {
            return;
        }
        if (!event.markClientAttached(clientId)) {
            return;
        }
        INSTANCE.clientStats(event.getGroup(), clientId).start(event.getAction());
    }

    public static void finish(RpcCallEvent event, int status, String clientId, String responsePreview) {
        if (event == null || !event.markCompleted()) {
            return;
        }
        long now = System.currentTimeMillis();
        long duration = Math.max(0, now - event.getStartedAt());
        event.setEndedAt(now);
        event.setDurationMs(duration);
        event.setResponseStatus(status);
        event.setResponsePreview(truncate(responsePreview));
        setClient(event, clientId);
        detectRisk(event, responsePreview);
        event.setResponseOk(parseOk(responsePreview));
        INSTANCE.completeEvent(event, status == 0, duration);
    }

    public static void failed(RpcCallEvent event, String clientId, String error) {
        if (event == null || !event.markCompleted()) {
            return;
        }
        long now = System.currentTimeMillis();
        long duration = Math.max(0, now - event.getStartedAt());
        event.setEndedAt(now);
        event.setDurationMs(duration);
        event.setResponsePreview(truncate(error));
        event.setError(error);
        setClient(event, clientId);
        detectRisk(event, error);
        INSTANCE.completeEvent(event, false, duration);
    }

    /**
     * 根据返回内容做风控判定，命中则记录第一条命中的规则。
     */
    private static void detectRisk(RpcCallEvent event, String text) {
        if (event.hasRisk()) {
            return;
        }
        String reason = RiskRules.match(text);
        if (reason != null) {
            event.markRisk(reason);
        }
    }

    /**
     * 统一收口：有效成功需要同时满足 status=0 + ok=true + 未命中风控。
     * <ul>
     *     <li>命中风控 → 风控</li>
     *     <li>status != 0 → 失败</li>
     *     <li>status = 0 但缺少 ok 或 ok != true → 无效成功</li>
     *     <li>其余 → 成功</li>
     * </ul>
     */
    private void completeEvent(RpcCallEvent event, boolean statusOk, long duration) {
        boolean risk = event.hasRisk();
        boolean valid = statusOk && !risk && Boolean.TRUE.equals(event.getResponseOk());
        boolean invalid = statusOk && !risk && !valid;

        if (risk) {
            event.setStatus(RpcCallEvent.STATUS_RISK);
            totalRisk.incrementAndGet();
        } else if (invalid) {
            event.setStatus(RpcCallEvent.STATUS_INVALID);
            totalInvalid.incrementAndGet();
        } else if (statusOk) {
            event.setStatus(RpcCallEvent.STATUS_SUCCESS);
            totalSuccess.incrementAndGet();
        } else {
            event.setStatus(RpcCallEvent.STATUS_FAILED);
            totalFailed.incrementAndGet();
        }

        running.decrementAndGet();
        completeStats(event, statusOk, risk, invalid, duration);
        completeClientStats(event, statusOk, risk, invalid, duration);
    }

    /**
     * 读取响应 JSON 顶层的 ok 字段，缺失或无法解析时返回 null（严格模式下不算有效成功）。
     */
    private static Boolean parseOk(String text) {
        if (StringUtils.isBlank(text)) {
            return null;
        }
        try {
            JSONObject json = JSONObject.parseObject(text);
            if (json == null) {
                return null;
            }
            Object value = json.get("ok");
            if (value instanceof Boolean) {
                return (Boolean) value;
            }
            if (value instanceof String) {
                String flag = ((String) value).trim();
                if ("true".equalsIgnoreCase(flag)) {
                    return Boolean.TRUE;
                }
                if ("false".equalsIgnoreCase(flag)) {
                    return Boolean.FALSE;
                }
                return null;
            }
            if (value instanceof Number) {
                return ((Number) value).intValue() != 0;
            }
            return null;
        } catch (Exception e) {
            return null;
        }
    }

    public static void packetReceived(RpcCallEvent event, SekiroPacket packet, boolean finalPacket) {
        if (event == null) {
            return;
        }
        String contentType = packet.getHeader(Constants.PAYLOAD_CONTENT_TYPE.PAYLOAD_CONTENT_TYPE);
        String text = decodePayload(event, packet, contentType);
        detectRisk(event, text);
        event.setResponseType(contentType);
        event.setResponseBytes(event.getResponseBytes() + (packet.getData() == null ? 0 : packet.getData().length));
        event.setResponsePreview(appendPreview(event.getResponsePreview(), text));
        if (!finalPacket) {
            event.setStatus(RpcCallEvent.STATUS_STREAMING);
            return;
        }
        completePacket(event, packet, contentType, text);
    }

    private static void completePacket(RpcCallEvent event, SekiroPacket packet, String contentType, String text) {
        if (!event.markCompleted()) {
            return;
        }
        Integer status = parseStatus(packet.getHeader(Constants.REVERSED_WORDS.RESPONSE_STATUS));
        if (status == null && isJson(contentType)) {
            status = parseJsonStatus(text);
        }
        if (status == null) {
            status = 0;
        }
        long now = System.currentTimeMillis();
        long duration = Math.max(0, now - event.getStartedAt());
        event.setEndedAt(now);
        event.setDurationMs(duration);
        event.setResponseStatus(status);
        setClient(event, packet.getHeader(Constants.COMMON_HEADERS.HEADER_CLIENT_ID));
        detectRisk(event, text);
        Boolean responseOk = parseOk(text);
        if (responseOk == null) {
            // 分段返回时，完整报文在累积的预览里再试一次
            responseOk = parseOk(event.getResponsePreview());
        }
        event.setResponseOk(responseOk);
        INSTANCE.completeEvent(event, status == 0, duration);
    }

    public JSONObject metrics() {
        JSONObject root = new JSONObject(new LinkedHashMap<>());
        JSONObject summary = new JSONObject(new LinkedHashMap<>());
        summary.put("started", totalStarted.get());
        summary.put("success", totalSuccess.get());
        summary.put("failed", totalFailed.get());
        summary.put("risk", totalRisk.get());
        summary.put("invalid", totalInvalid.get());
        summary.put("running", running.get());
        summary.put("actionCount", actions.size());
        summary.put("deviceCount", clients.size());
        summary.put("updatedAt", System.currentTimeMillis());
        root.put("summary", summary);

        JSONArray actionArray = new JSONArray();
        List<ActionStatsSnapshot> snapshots = new ArrayList<>();
        for (ActionStats stats : actions.values()) {
            snapshots.add(stats.snapshot());
        }
        snapshots.sort(Comparator.comparingLong(ActionStatsSnapshot::getStarted).reversed());
        for (ActionStatsSnapshot snapshot : snapshots) {
            JSONObject item = new JSONObject(new LinkedHashMap<>());
            item.put("group", snapshot.getGroup());
            item.put("action", snapshot.getAction());
            item.put("started", snapshot.getStarted());
            item.put("success", snapshot.getSuccess());
            item.put("failed", snapshot.getFailed());
            item.put("risk", snapshot.getRisk());
            item.put("invalid", snapshot.getInvalid());
            item.put("completed", snapshot.getCompleted());
            item.put("avgMs", snapshot.getAvgMs());
            item.put("maxMs", snapshot.getMaxDuration());
            item.put("p95Ms", snapshot.getP95Ms());
            item.put("lastAt", snapshot.getLastAt());
            actionArray.add(item);
        }
        root.put("actions", actionArray);

        JSONObject riskRules = new JSONObject(new LinkedHashMap<>());
        riskRules.put("keywords", RiskRules.keywords());
        riskRules.put("regex", RiskRules.regexes());
        root.put("riskRules", riskRules);
        return root;
    }

    public List<RpcCallEvent> events(int limit, String group, String action, String search, boolean failedOnly, long sinceId) {
        return events(limit, group, action, null, search, failedOnly, sinceId);
    }

    public List<RpcCallEvent> events(int limit, String group, String action, String clientId, String search, boolean failedOnly, long sinceId) {
        List<RpcCallEvent> result = new ArrayList<>();
        String normalizedSearch = StringUtils.lowerCase(StringUtils.trimToEmpty(search));
        for (RpcCallEvent event : recentEvents) {
            if (event.getId() <= sinceId) {
                continue;
            }
            if (StringUtils.isNotBlank(group) && !StringUtils.equals(event.getGroup(), group)) {
                continue;
            }
            if (StringUtils.isNotBlank(action) && !StringUtils.equals(event.getAction(), action)) {
                continue;
            }
            if (StringUtils.isNotBlank(clientId) && !StringUtils.equals(event.getClientId(), clientId)) {
                continue;
            }
            if (failedOnly && !RpcCallEvent.STATUS_FAILED.equals(event.getStatus())) {
                continue;
            }
            if (StringUtils.isNotBlank(normalizedSearch)
                    && !StringUtils.lowerCase(event.getAction() + " " + event.getGroup() + " "
                    + StringUtils.defaultString(event.getClientId()) + " "
                    + StringUtils.defaultString(event.getRequestPreview()) + " "
                    + StringUtils.defaultString(event.getResponsePreview()))
                    .contains(normalizedSearch)) {
                continue;
            }
            result.add(event);
        }
        result.sort(Comparator.comparingLong(RpcCallEvent::getId).reversed());
        if (limit > 0 && result.size() > limit) {
            return new ArrayList<>(result.subList(0, limit));
        }
        return result;
    }

    private void completeStats(RpcCallEvent event, boolean ok, boolean risk, boolean invalid, long duration) {
        String statsKey = event.getGroup() + "\u0000" + event.getAction();
        ActionStats stats = actions.get(statsKey);
        if (stats != null) {
            stats.complete(ok, risk, invalid, duration);
        }
    }

    private void completeClientStats(RpcCallEvent event, boolean ok, boolean risk, boolean invalid, long duration) {
        if (!event.hasClientAttached()) {
            return;
        }
        String clientId = event.getClientId();
        if (StringUtils.isBlank(clientId)) {
            return;
        }
        ClientStats stats = clients.get(event.getGroup() + "\u0000" + clientId);
        if (stats != null) {
            stats.complete(event.getAction(), ok, risk, invalid, duration, event.getResponseBytes());
        }
    }

    private ClientStats clientStats(String group, String clientId) {
        String key = group + "\u0000" + clientId;
        return clients.computeIfAbsent(key, k -> new ClientStats(group, clientId));
    }

    /**
     * 设备维度的调用统计快照，按调用量倒序返回。
     */
    public List<ClientStatsSnapshot> clientSnapshots() {
        List<ClientStatsSnapshot> snapshots = new ArrayList<>();
        for (ClientStats stats : clients.values()) {
            snapshots.add(stats.snapshot());
        }
        snapshots.sort(Comparator.comparingLong(ClientStatsSnapshot::getStarted).reversed());
        return snapshots;
    }

    private void appendEvent(RpcCallEvent event) {
        synchronized (recentEvents) {
            recentEvents.addLast(event);
            while (recentEvents.size() > MAX_EVENTS) {
                recentEvents.pollFirst();
            }
        }
    }

    private static String resolveSource(Channel channel) {
        if (channel == null) {
            return "RPC";
        }
        if (channel.pipeline().get(SekiroMsgEncoders.CommonRes2HttpEncoder.class) != null) {
            return "HTTP";
        }
        if (channel.pipeline().get(ServiceSekiroInvoker.class) != null) {
            return "TCP";
        }
        return "RPC";
    }

    private static String decodePayload(RpcCallEvent event, SekiroPacket packet, String contentType) {
        byte[] data = packet.getData();
        if (data == null || data.length == 0) {
            return "";
        }
        if (Constants.PAYLOAD_CONTENT_TYPE.CONTENT_TYPE_SEKIRO_FAST_JSON.equals(contentType)) {
            try {
                return SekiroFastJson.quickJsonDecode(data, event.getClientId()).getFinalJson();
            } catch (Exception e) {
                log.warn("decode sekiro fast json response failed", e);
            }
        }
        if (isText(contentType)) {
            Charset charset = StandardCharsets.UTF_8;
            ContentType parsed = ContentType.from(contentType);
            if (parsed != null && StringUtils.isNotBlank(parsed.getCharset())) {
                try {
                    charset = Charset.forName(parsed.getCharset());
                } catch (Exception ignored) {
                    // fall back to UTF-8
                }
            }
            return new String(data, charset);
        }
        return "[binary payload: " + data.length + " bytes]";
    }

    private static boolean isText(String contentType) {
        if (StringUtils.isBlank(contentType)) {
            return true;
        }
        String value = StringUtils.lowerCase(contentType);
        return StringUtils.startsWith(value, "text/")
                || StringUtils.contains(value, "json")
                || StringUtils.contains(value, "xml")
                || StringUtils.contains(value, "javascript")
                || StringUtils.contains(value, "x-www-form-urlencoded");
    }

    private static boolean isJson(String contentType) {
        return StringUtils.containsIgnoreCase(StringUtils.defaultString(contentType), "json");
    }

    private static Integer parseStatus(String value) {
        if (StringUtils.isBlank(value)) {
            return null;
        }
        try {
            return Integer.valueOf(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Integer parseJsonStatus(String text) {
        try {
            JSONObject json = JSONObject.parseObject(text);
            return json == null ? null : json.getInteger("status");
        } catch (Exception e) {
            return null;
        }
    }

    private static String appendPreview(String current, String append) {
        String combined = StringUtils.defaultString(current) + StringUtils.defaultString(append);
        return truncate(combined);
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= MAX_PREVIEW ? value : value.substring(0, MAX_PREVIEW);
    }
}
