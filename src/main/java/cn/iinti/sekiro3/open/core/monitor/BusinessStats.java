package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 业务维度（business_id）的调用统计：调用次数、成功/失败/风控/无效、被开关拒绝的次数与耗时。
 * 统计生命周期跟随进程，业务开关状态也在内存中维护，进程重启后全部恢复启用。
 */
public class BusinessStats {
    private static final int MAX_LATENCIES = 512;

    @Getter
    private final String businessId;

    private long started;
    private long success;
    private long failed;
    private long risk;
    private long invalid;
    private long denied;
    private long running;
    private long totalDuration;
    private long maxDuration;
    private long lastAt;

    private final ArrayDeque<Long> latencies = new ArrayDeque<>();

    public BusinessStats(String businessId) {
        this.businessId = businessId;
    }

    /**
     * 一次调用通过开关校验并开始调度。
     */
    public synchronized void start() {
        started++;
        running++;
    }

    /**
     * 一次调用被业务开关拒绝（未创建调用记录）。
     */
    public synchronized void deny() {
        started++;
        denied++;
    }

    /**
     * @param ok      响应状态是否为 0
     * @param risk    返回内容是否命中风控规则
     * @param invalid status=0 但不满足有效成功条件（无 ok 或 ok != true）
     */
    public synchronized void complete(boolean ok, boolean risk, boolean invalid, long duration) {
        running = Math.max(0, running - 1);
        if (risk) {
            this.risk++;
        } else if (invalid) {
            this.invalid++;
        } else if (ok) {
            success++;
        } else {
            failed++;
        }
        if (duration >= 0) {
            totalDuration += duration;
            maxDuration = Math.max(maxDuration, duration);
            latencies.addLast(duration);
            if (latencies.size() > MAX_LATENCIES) {
                latencies.removeFirst();
            }
        }
        lastAt = System.currentTimeMillis();
    }

    public synchronized BusinessStatsSnapshot snapshot() {
        List<Long> copiedLatencies = new ArrayList<>(latencies);
        if (!copiedLatencies.isEmpty()) {
            Collections.sort(copiedLatencies);
        }
        return new BusinessStatsSnapshot(
                businessId,
                started,
                success,
                failed,
                risk,
                invalid,
                denied,
                running,
                success + failed + risk + invalid,
                totalDuration,
                maxDuration,
                lastAt,
                copiedLatencies
        );
    }
}
