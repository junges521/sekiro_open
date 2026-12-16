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

    private final long id;
    private final long startedAt;
    private final String source;
    private final String group;
    private final String action;
    private final String requestPreview;

    @Setter
    private volatile String clientId;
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

    @Getter(AccessLevel.NONE)
    private final AtomicBoolean completionGuard = new AtomicBoolean();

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
}
