package cn.iinti.sekiro3.open.core.client;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * 在线设备快照，供控制台展示设备连接信息。
 */
@Getter
@AllArgsConstructor
public class OnlineClient {
    private final String group;
    private final String clientId;
    private final String remote;
    private final long connectedAt;
}
