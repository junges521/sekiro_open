package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.List;

/**
 * 业务维度（business_id）的调用统计快照，供控制台展示业务调用情况与开关状态。
 */
@Getter
public class BusinessStatsSnapshot {
    private final String businessId;
    private final long started;
    private final long success;
    private final long failed;
    private final long risk;
    private final long invalid;
    private final long denied;
    private final long running;
    private final long completed;
    private final long totalDuration;
    private final long maxDuration;
    private final long lastAt;
    private final List<Long> latencies;

    public BusinessStatsSnapshot(
            String businessId,
            long started,
            long success,
            long failed,
            long risk,
            long invalid,
            long denied,
            long running,
            long completed,
            long totalDuration,
            long maxDuration,
            long lastAt,
            List<Long> latencies
    ) {
        this.businessId = businessId;
        this.started = started;
        this.success = success;
        this.failed = failed;
        this.risk = risk;
        this.invalid = invalid;
        this.denied = denied;
        this.running = running;
        this.completed = completed;
        this.totalDuration = totalDuration;
        this.maxDuration = maxDuration;
        this.lastAt = lastAt;
        this.latencies = latencies;
    }

    public double getAvgMs() {
        return completed == 0 ? 0 : (double) totalDuration / completed;
    }

    public double getP95Ms() {
        if (latencies.isEmpty()) {
            return 0;
        }
        int index = (int) Math.ceil(latencies.size() * 0.95D) - 1;
        return latencies.get(Math.max(0, Math.min(index, latencies.size() - 1)));
    }

    public double getSuccessRate() {
        return completed == 0 ? 0 : (double) success * 100D / completed;
    }
}
