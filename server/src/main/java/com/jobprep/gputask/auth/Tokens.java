package com.jobprep.gputask.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * 令牌是随机生成的长字符串，猜不出来，所以用 SHA-256 就够。
 * 用户自己设的密码容易被猜中，那种情况要用 BCrypt 这类慢哈希。
 */
public final class Tokens {

    private Tokens() {
    }

    public static String sha256(String token) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(token.getBytes(StandardCharsets.UTF_8)));
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
