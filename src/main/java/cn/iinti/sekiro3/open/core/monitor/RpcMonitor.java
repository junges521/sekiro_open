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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public final class RpcMonitor {
    private static final int MAX_EVENTS = 300;
    private static final int MAX_PREVIEW = 8 * 1024;

    /**
     * 业务 ID 参数名：调用方可携带 business_id，用于业务维度统计与业务开关调用控制。
     */
    public static final String BUSINESS_ID = "business_id";

    private static final RpcMonitor INSTANCE = new RpcMonitor();

    private final AtomicLong idGenerator = new AtomicLong();
    private final AtomicLong totalStarted = new AtomicLong();
    private final AtomicLong totalSuccess = new AtomicLong();
    private final AtomicLong totalFailed = new AtomicLong();
    private final AtomicLong totalRisk = new AtomicLong();
    private final AtomicLong totalInvalid = new AtomicLong();
    private final AtomicInteger running = new AtomicInteger();
    private final ConcurrentSkipListMap<String, ActionStats> actions = new ConcurrentSkipListMap<>();
    private final ConcurrentSkipListMap<String, BusinessStats> businesses = new ConcurrentSkipListMap<>();
    private final ConcurrentSkipListMap<String, ClientStats> clients = new ConcurrentSkipListMap<>();
    private final Set<String> disabledBusinesses = ConcurrentHashMap.newKeySet();
    private final Deque<RpcCallEvent> recentEvents = new ConcurrentLinkedDeque<>();

    private RpcMonitor() {
    }

    public static RpcMonitor get() {
        return INSTANCE;
    }

    public static RpcCallEvent start(JSONObject request, Channel requestChannel) {
        String group = StringUtils.defaultIfBlank(request.getString(Constants.REVERSED_WORDS.GROUP), "unknown");
        String action = StringUtils.defaultIfBlank(request.getString(Constants.REVERSED_WORDS.ACTION), "unknown");
        String businessId = StringUtils.trimToNull(request.getString(BUSINESS_ID));
        String requestPreview = truncate(request.toJSONString());
        RpcCallEvent event = new RpcCallEvent(
                INSTANCE.idGenerator.incrementAndGet(),
                System.currentTimeMillis(),
                resolveSource(requestChannel),
                group,
                action,
                requestPreview
        );
        event.setBusinessId(businessId);

        String statsKey = group + "\u0000" + action;
        ActionStats stats = INSTANCE.actions.computeIfAbsent(statsKey, key -> new ActionStats(group, action));
        stats.start();
        if (businessId != null) {
            INSTANCE.businessStats(businessId).start();
        }
        INSTANCE.totalStarted.incrementAndGet();
        INSTANCE.running.incrementAndGet();
        INSTANCE.appendEvent(event);
        return event;
    }

    /**
     * 业务开关：business_id 为空时不做控制，始终允许。
     */
    public boolean isBusinessEnabled(String businessId) {
        return StringUtils.isBlank(businessId) || !disabledBusinesses.contains(businessId);
    }

    public void setBusinessEnabled(String businessId, boolean enabled) {
        if (StringUtils.isBlank(businessId)) {
            return;
        }
        if (enabled) {
            disabledBusinesses.remove(businessId);
        } else {
            disabledBusinesses.add(businessId);
        }
    }

    /**
     * 被业务开关拒绝的调用没有调用记录，单独计数便于观察拦截量。
     */
    public static void recordDenied(String businessId) {
        if (StringUtils.isBlank(businessId)) {
            return;
        }
        INSTANCE.businessStats(businessId.trim()).deny();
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
        applyOutcome(event, responsePreview);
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
        detectRiskByKeyword(event, error);
        INSTANCE.completeEvent(event, false, duration);
    }

    /**
     * 根据返回内容做关键字风控判定（仅在设备没有上报 risked 时兜底使用）。
     */
    private static void detectRiskByKeyword(RpcCallEvent event, String text) {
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
        completeBusinessStats(event, statusOk, risk, invalid, duration);
    }

    /**
     * 解析本次调用的业务判定字段：
     * <p>
     * 设备通常把业务结果序列化成 JSON 放在响应的 data 字段里（{@code {"status":0,"data":"{\"ok\":true,\"risked\":false}"}}），
     * 因此 ok / risked 优先从 data 的业务 JSON 中读取，取不到再回退到响应顶层。
     * <p>
     * 风控判定以设备上报的 risked 为准；设备没有上报时才用关键字/正则兜底。
     */
    private static void applyOutcome(RpcCallEvent event, String text) {
        JSONObject outer = parseJsonObject(text);
        if (outer == null) {
            // 分段返回时，完整报文在累积的预览里
            outer = parseJsonObject(event.getResponsePreview());
        }
        JSONObject business = resolveBusinessJson(outer);

        Boolean ok = readFlag(business, "ok");
        if (ok == null) {
            ok = readFlag(outer, "ok");
        }
        Boolean risked = readFlag(business, "risked");
        if (risked == null) {
            risked = readFlag(outer, "risked");
        }

        event.setResponseOk(ok);
        event.setResponseRisked(risked);

        if (Boolean.TRUE.equals(risked)) {
            event.markRisk("device:risked");
        } else if (risked == null) {
            detectRiskByKeyword(event, text);
            if (!event.hasRisk()) {
                detectRiskByKeyword(event, event.getResponsePreview());
            }
        }
    }

    private static JSONObject parseJsonObject(String text) {
        if (StringUtils.isBlank(text)) {
            return null;
        }
        try {
            return JSONObject.parseObject(text);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 取 data 里的业务 JSON（可能是 JSON 字符串，也可能是嵌套对象），拿不到就返回外层对象。
     */
    private static JSONObject resolveBusinessJson(JSONObject outer) {
        if (outer == null) {
            return null;
        }
        Object data = outer.get("data");
        if (data instanceof String) {
            JSONObject inner = parseJsonObject((String) data);
            if (inner != null) {
                return inner;
            }
        } else if (data instanceof JSONObject) {
            return (JSONObject) data;
        }
        return outer;
    }

    /**
     * 读取布尔字段，缺失或类型无法识别时返回 null。
     */
    private static Boolean readFlag(JSONObject json, String key) {
        if (json == null) {
            return null;
        }
        Object value = json.get(key);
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
    }

    public static void packetReceived(RpcCallEvent event, SekiroPacket packet, boolean finalPacket) {
        if (event == null) {
            return;
        }
        String contentType = packet.getHeader(Constants.PAYLOAD_CONTENT_TYPE.PAYLOAD_CONTENT_TYPE);
        String text = decodePayload(event, packet, contentType);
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
            if (status == null) {
                // 分段返回时，单包文本不完整，回退到累积的完整预览
                status = parseJsonStatus(event.getResponsePreview());
            }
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
        applyOutcome(event, text);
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
                    + StringUtils.defaultString(event.getBusinessId()) + " "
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

    private BusinessStats businessStats(String businessId) {
        return businesses.computeIfAbsent(businessId, BusinessStats::new);
    }

    private void completeBusinessStats(RpcCallEvent event, boolean ok, boolean risk, boolean invalid, long duration) {
        if (event.getBusinessId() == null) {
            return;
        }
        BusinessStats stats = businesses.get(event.getBusinessId());
        if (stats != null) {
            stats.complete(ok, risk, invalid, duration);
        }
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

    /**
     * 业务维度的调用统计快照，按调用量倒序返回。
     */
    public List<BusinessStatsSnapshot> businessSnapshots() {
        List<BusinessStatsSnapshot> snapshots = new ArrayList<>();
        for (BusinessStats stats : businesses.values()) {
            snapshots.add(stats.snapshot());
        }
        snapshots.sort(Comparator.comparingLong(BusinessStatsSnapshot::getStarted).reversed());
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
