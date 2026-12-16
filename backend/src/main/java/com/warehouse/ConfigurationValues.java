package com.warehouse;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ConfigurationValues {
    private final SecureRandom random = new SecureRandom();
    private final SecretKeySpec encryptionKey;
    final String bootstrapToken;
    final String serviceKey;
    final URI aiUrl;
    final Path workDir;
    private final Set<String> sourceTargets;
    private final Set<String> modelTargets;

    ConfigurationValues(@Value("${warehouse.master-key}") String masterKey,
                        @Value("${warehouse.bootstrap-token}") String bootstrapToken,
                        @Value("${warehouse.service-key}") String serviceKey,
                        @Value("${warehouse.ai-url}") URI aiUrl,
                        @Value("${warehouse.work-dir}") String workDir,
                        @Value("${warehouse.source-targets}") String sources,
                        @Value("${warehouse.model-targets}") String models) {
        byte[] binary;
        try {
            binary = Base64.getDecoder().decode(masterKey);
        } catch (IllegalArgumentException error) {
            throw new IllegalStateException("MASTER_KEY 必须是 Base64 编码的 32 字节随机值");
        }
        if (binary.length != 32 || bootstrapToken.length() < 32 || serviceKey.length() < 32) {
            throw new IllegalStateException("MASTER_KEY、BOOTSTRAP_TOKEN 和 AI_SERVICE_KEY 缺失或长度不合规");
        }
        this.encryptionKey = new SecretKeySpec(binary, "AES");
        this.bootstrapToken = bootstrapToken;
        this.serviceKey = serviceKey;
        this.aiUrl = aiUrl;
        this.workDir = Path.of(workDir).toAbsolutePath().normalize();
        this.sourceTargets = allowlist(sources);
        this.modelTargets = allowlist(models);
    }

    private Set<String> allowlist(String raw) {
        return Arrays.stream(raw.split(",")).map(String::strip)
            .map(value -> value.toLowerCase(Locale.ROOT)).filter(value -> !value.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    }

    void requireSource(String host, int port) {
        if (!host.matches("[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}") || port < 1 || port > 65535 ||
            !sourceTargets.contains((host + ":" + port).toLowerCase(Locale.ROOT))) {
            throw Api.deny("数据源地址未列入部署允许清单");
        }
    }

    URI requireModel(String baseUrl) {
        URI uri;
        try {
            uri = URI.create(baseUrl);
        } catch (IllegalArgumentException error) {
            throw Api.bad("模型连接地址无效");
        }
        String host = uri.getHost();
        boolean https = "https".equals(uri.getScheme());
        boolean http = "http".equals(uri.getScheme());
        int port = uri.getPort() < 0 ? (https ? 443 : 80) : uri.getPort();
        if (host == null || !(https || http) || uri.getRawUserInfo() != null || uri.getRawQuery() != null ||
            uri.getRawFragment() != null || !modelTargets.contains(
                (uri.getScheme() + "://" + host + ":" + port).toLowerCase(Locale.ROOT))) {
            throw Api.deny("模型连接地址未列入部署允许清单");
        }
        return uri;
    }

    String encrypt(String plain) {
        byte[] nonce = new byte[12];
        random.nextBytes(nonce);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, encryptionKey, new GCMParameterSpec(128, nonce));
            byte[] ciphertext = cipher.doFinal(plain.getBytes(StandardCharsets.UTF_8));
            byte[] packed = java.nio.ByteBuffer.allocate(nonce.length + ciphertext.length)
                .put(nonce).put(ciphertext).array();
            return Base64.getEncoder().encodeToString(packed);
        } catch (java.security.GeneralSecurityException error) {
            throw new IllegalStateException("无法加密服务凭据");
        }
    }

    String decrypt(String packed) {
        if (packed == null) return "";
        try {
            byte[] bytes = Base64.getDecoder().decode(packed);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, encryptionKey, new GCMParameterSpec(128, Arrays.copyOf(bytes, 12)));
            return new String(cipher.doFinal(Arrays.copyOfRange(bytes, 12, bytes.length)), StandardCharsets.UTF_8);
        } catch (java.security.GeneralSecurityException | IllegalArgumentException error) {
            throw Api.unavailable("无法读取配置凭据，请检查部署主密钥");
        }
    }

    String token() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    static boolean matches(String first, String second) {
        return first != null && second != null && MessageDigest.isEqual(
            first.getBytes(StandardCharsets.UTF_8), second.getBytes(StandardCharsets.UTF_8));
    }
}
