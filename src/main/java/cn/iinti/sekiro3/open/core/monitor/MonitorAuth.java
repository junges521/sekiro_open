package cn.iinti.sekiro3.open.core.monitor;

import cn.iinti.sekiro3.business.netty.handler.codec.http.FullHttpRequest;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.UUID;

/**
 * Dashboard access gate, keeps the console login-required like the paid edition.
 */
public final class MonitorAuth {
    public static final String COOKIE_NAME = "SEKIRO_DASH_TOKEN";
    private static final String PASSWORD = resolvePassword();
    private static final String TOKEN = UUID.randomUUID().toString().replace("-", "");

    private MonitorAuth() {
    }

    public static boolean login(String password) {
        return constantTimeEquals(password, PASSWORD);
    }

    public static String token() {
        return TOKEN;
    }

    public static boolean authorized(FullHttpRequest request) {
        String cookie = request.headers().get("Cookie");
        if (StringUtils.isBlank(cookie)) {
            return false;
        }
        for (String part : cookie.split(";")) {
            String item = part.trim();
            int eq = item.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            if (COOKIE_NAME.equals(item.substring(0, eq))) {
                return constantTimeEquals(item.substring(eq + 1), TOKEN);
            }
        }
        return false;
    }

    public static String cookieValue() {
        return COOKIE_NAME + "=" + TOKEN + "; Path=/; HttpOnly; SameSite=Lax; Max-Age=43200";
    }

    public static String clearCookieValue() {
        return COOKIE_NAME + "=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0";
    }

    private static boolean constantTimeEquals(String left, String right) {
        if (left == null || right == null) {
            return false;
        }
        return MessageDigest.isEqual(
                left.getBytes(StandardCharsets.UTF_8),
                right.getBytes(StandardCharsets.UTF_8));
    }

    private static String resolvePassword() {
        String fromProperty = System.getProperty("sekiro.dashboard.password");
        if (StringUtils.isNotBlank(fromProperty)) {
            return fromProperty;
        }
        String fromEnv = System.getenv("SEKIRO_DASHBOARD_PASSWORD");
        if (StringUtils.isNotBlank(fromEnv)) {
            return fromEnv;
        }
        return "xhs2026";
    }
}
