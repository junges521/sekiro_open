package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.List;

@Getter
public class ActionStatsSnapshot {
    private final String group;
    private final String action;
    private final long started;
    private final long success;
    private final long failed;
    private final long risk;
    private final long invalid;
    private final long completed;
    private final long totalDuration;
    private final long maxDuration;
    private final List<Long> latencies;
    private final long lastAt;

    public ActionStatsSnapshot(
            String group,
            String action,
            long started,
            long success,
            long failed,
            long risk,
            long invalid,
            long completed,
            long totalDuration,
            long maxDuration,
            List<Long> latencies,
            long lastAt
    ) {
        this.group = group;
        this.action = action;
        this.started = started;
        this.success = success;
        this.failed = failed;
        this.risk = risk;
        this.invalid = invalid;
        this.completed = completed;
        this.totalDuration = totalDuration;
        this.maxDuration = maxDuration;
        this.latencies = latencies;
        this.lastAt = lastAt;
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
