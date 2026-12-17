package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 设备维度的调用统计：同一个 group 下每个 clientId 的调用次数、成功/失败/风控/无效成功、耗时与流量。
 * 统计生命周期跟随进程，设备下线后历史数据仍然保留，便于排查"哪台设备在掉调用"。
 */
public class ClientStats {
    private static final int MAX_LATENCIES = 512;
    private static final int MAX_ACTIONS = 64;
    private static final String OTHER_ACTION = "__other__";

    @Getter
    private final String group;
    @Getter
    private final String clientId;

    private long started;
    private long success;
    private long failed;
    private long risk;
    private long invalid;
    private long running;
    private long totalDuration;
    private long maxDuration;
    private long responseBytes;
    private long lastAt;

    private final ArrayDeque<Long> latencies = new ArrayDeque<>();
    /**
     * action -> [started, success, failed, risk, invalid]
     */
    private final Map<String, long[]> actionCounters = new LinkedHashMap<>();

    public ClientStats(String group, String clientId) {
        this.group = group;
        this.clientId = clientId;
    }

    public synchronized void start(String action) {
        started++;
        running++;
        actionCounter(action)[0]++;
    }

    /**
     * @param ok      响应状态是否为 0
     * @param risk    返回内容是否命中风控规则
     * @param invalid status=0 但不满足有效成功条件（无 ok 或 ok != true）
     */
    public synchronized void complete(String action, boolean ok, boolean risk, boolean invalid, long duration, long bytes) {
        running = Math.max(0, running - 1);
        long[] counter = actionCounter(action);
        if (risk) {
            this.risk++;
            counter[3]++;
        } else if (invalid) {
            this.invalid++;
            counter[4]++;
        } else if (ok) {
            success++;
            counter[1]++;
        } else {
            failed++;
            counter[2]++;
        }
        if (duration >= 0) {
            totalDuration += duration;
            maxDuration = Math.max(maxDuration, duration);
            latencies.addLast(duration);
            if (latencies.size() > MAX_LATENCIES) {
                latencies.removeFirst();
            }
        }
        responseBytes += Math.max(0, bytes);
        lastAt = System.currentTimeMillis();
    }

    public synchronized ClientStatsSnapshot snapshot() {
        List<Long> copiedLatencies = new ArrayList<>(latencies);
        if (!copiedLatencies.isEmpty()) {
            Collections.sort(copiedLatencies);
        }

        List<ClientStatsSnapshot.ActionCount> actions = new ArrayList<>();
        for (Map.Entry<String, long[]> entry : actionCounters.entrySet()) {
            long[] counter = entry.getValue();
            actions.add(new ClientStatsSnapshot.ActionCount(
                    entry.getKey(), counter[0], counter[1], counter[2], counter[3], counter[4]));
        }
        actions.sort(Comparator.comparingLong(ClientStatsSnapshot.ActionCount::getStarted).reversed());

        return new ClientStatsSnapshot(
                group,
                clientId,
                started,
                success,
                failed,
                risk,
                invalid,
                running,
                success + failed + risk + invalid,
                totalDuration,
                maxDuration,
                responseBytes,
                lastAt,
                copiedLatencies,
                actions
        );
    }

    private long[] actionCounter(String action) {
        String key = (action == null || action.isEmpty()) ? "unknown" : action;
        long[] counter = actionCounters.get(key);
        if (counter != null) {
            return counter;
        }
        if (actionCounters.size() >= MAX_ACTIONS) {
            // 维度数量封顶，避免异常流量下内存无限增长
            key = OTHER_ACTION;
            counter = actionCounters.get(key);
            if (counter == null) {
                counter = new long[5];
                actionCounters.put(key, counter);
            }
            return counter;
        }
        counter = new long[5];
        actionCounters.put(key, counter);
        return counter;
    }
}
