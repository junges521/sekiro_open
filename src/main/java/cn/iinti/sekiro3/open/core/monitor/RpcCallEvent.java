package cn.iinti.sekiro3.open.core.monitor;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;

import java.util.concurrent.atomic.AtomicBoolean;

@Getter
public class RpcCallEvent {
    public static final String STATUS_RUNNING = "RUNNING";
    public static final String STATUS_STREAMING = "STREAMING";
    public static final String STATUS_SUCCESS = "SUCCESS";
    public static final String STATUS_FAILED = "FAILED";
    public static final String STATUS_RISK = "RISK";
    /**
     * status=0 但不满足有效成功条件（缺少 ok 或 ok != true，且未命中风控）。
     */
    public static final String STATUS_INVALID = "INVALID";

    private final long id;
    private final long startedAt;
    private final String source;
    private final String group;
    private final String action;
    private final String requestPreview;

    private volatile String clientId;
    /**
     * 调用方携带的业务 ID（business_id 参数），null 表示未携带。
     */
    @Setter
    private volatile String businessId;
    @Setter
    private volatile long endedAt;
    @Setter
    private volatile long durationMs = -1;
    @Setter
    private volatile String status = STATUS_RUNNING;
    @Setter
    private volatile Integer responseStatus;
    @Setter
    private volatile String responseType;
    @Setter
    private volatile long responseBytes;
    @Setter
    private volatile String responsePreview;
    @Setter
    private volatile String error;
    private volatile String riskReason;
    /**
     * 业务结果里的 ok 字段（优先取 data 的业务 JSON，回退响应顶层），null 表示响应里没有该字段。
     */
    @Setter
    private volatile Boolean responseOk;
    /**
     * 设备上报的风控标记（业务结果里的 risked 字段），null 表示设备没有上报。
     */
    @Setter
    private volatile Boolean responseRisked;

    @Getter(AccessLevel.NONE)
    private final AtomicBoolean completionGuard = new AtomicBoolean();

    @Getter(AccessLevel.NONE)
    private final AtomicBoolean clientAttachGuard = new AtomicBoolean();

    @Getter(AccessLevel.NONE)
    private final AtomicBoolean riskGuard = new AtomicBoolean();

    public RpcCallEvent(long id, long startedAt, String source, String group, String action, String requestPreview) {
        this.id = id;
        this.startedAt = startedAt;
        this.source = source;
        this.group = group;
        this.action = action;
        this.requestPreview = requestPreview;
    }

    public boolean markCompleted() {
        return completionGuard.compareAndSet(false, true);
    }

    /**
     * 绑定处理本次调用的设备。同一次调用只绑定一次，避免设备统计被重复计数。
     */
    public boolean markClientAttached(String clientId) {
        if (clientId == null || clientId.trim().isEmpty()) {
            return false;
        }
        if (!clientAttachGuard.compareAndSet(false, true)) {
            return false;
        }
        this.clientId = clientId;
        return true;
    }

    public boolean hasClientAttached() {
        return clientAttachGuard.get();
    }

    /**
     * 标记本次调用命中风控规则。同一次调用只记录第一条命中的规则。
     */
    public boolean markRisk(String reason) {
        if (reason == null || reason.trim().isEmpty()) {
            return false;
        }
        if (!riskGuard.compareAndSet(false, true)) {
            return false;
        }
        this.riskReason = reason;
        return true;
    }

    public boolean hasRisk() {
        return riskGuard.get();
    }
}
