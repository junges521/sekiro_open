package cn.iinti.sekiro3.open.core.monitor;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * 风控判定规则：根据调用返回内容判断本次调用是否被目标侧风控拦截。
 * <p>
 * 规则来源（系统属性优先于环境变量）：
 * <ul>
 *     <li>关键字：-Dsekiro.risk.keywords / SEKIRO_RISK_KEYWORDS，英文逗号分隔，忽略大小写的子串匹配</li>
 *     <li>正则：-Dsekiro.risk.regex / SEKIRO_RISK_REGEX，英文逗号分隔，忽略大小写</li>
 * </ul>
 * 未配置关键字时使用内置默认关键字；显式配置为空字符串表示关闭对应规则。
 */
@Slf4j
public final class RiskRules {
    private static final List<String> DEFAULT_KEYWORDS = Collections.unmodifiableList(Arrays.asList(
            "风控", "风险控制", "人机验证", "安全验证", "访问过于频繁", "访问频繁", "请求过于频繁",
            "频率限制", "账号异常", "登录异常", "设备异常", "已被封禁", "账号被封", "限制访问",
            "疑似机器人", "captcha", "risk control", "rate limit", "too many requests",
            "access denied", "forbidden", "blocked", "suspended", "anti-bot", "verify you are human"
    ));

    private static final List<String> KEYWORDS;
    private static final List<Pattern> REGEXES;

    static {
        String keywordConfig = resolve("sekiro.risk.keywords", "SEKIRO_RISK_KEYWORDS");
        String regexConfig = resolve("sekiro.risk.regex", "SEKIRO_RISK_REGEX");

        List<String> keywords = new ArrayList<>();
        if (keywordConfig == null) {
            keywords.addAll(DEFAULT_KEYWORDS);
        } else {
            for (String item : keywordConfig.split(",")) {
                String trimmed = item.trim().toLowerCase(Locale.ROOT);
                if (!trimmed.isEmpty()) {
                    keywords.add(trimmed);
                }
            }
        }
        KEYWORDS = Collections.unmodifiableList(keywords);

        List<Pattern> regexes = new ArrayList<>();
        if (StringUtils.isNotBlank(regexConfig)) {
            for (String item : regexConfig.split(",")) {
                String trimmed = item.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                try {
                    regexes.add(Pattern.compile(trimmed, Pattern.CASE_INSENSITIVE));
                } catch (PatternSyntaxException e) {
                    log.warn("ignore invalid risk regex: {}", trimmed);
                }
            }
        }
        REGEXES = Collections.unmodifiableList(regexes);

        log.info("risk rules loaded, keywords:{}, regex:{}", KEYWORDS.size(), REGEXES.size());
    }

    private RiskRules() {
    }

    /**
     * 返回命中的规则描述，未命中返回 null。
     */
    public static String match(String text) {
        if (StringUtils.isBlank(text)) {
            return null;
        }
        String lower = text.toLowerCase(Locale.ROOT);
        for (String keyword : KEYWORDS) {
            if (lower.contains(keyword)) {
                return "keyword:" + keyword;
            }
        }
        for (Pattern pattern : REGEXES) {
            if (pattern.matcher(text).find()) {
                return "regex:" + pattern.pattern();
            }
        }
        return null;
    }

    public static List<String> keywords() {
        return KEYWORDS;
    }

    public static List<String> regexes() {
        List<String> patterns = new ArrayList<>();
        for (Pattern pattern : REGEXES) {
            patterns.add(pattern.pattern());
        }
        return patterns;
    }

    private static String resolve(String property, String env) {
        String fromProperty = System.getProperty(property);
        if (fromProperty != null) {
            return fromProperty;
        }
        return System.getenv(env);
    }
}
