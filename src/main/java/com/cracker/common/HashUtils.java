package com.cracker.common;

public final class HashUtils {

    public static final String DEFAULT_CHARSET = "abcdefghijklmnopqrstuvwxyz0123456789";

    private HashUtils() {}

    public static byte[] hexToBytes(String hex) {
        String clean = hex.trim();
        if (clean.length() != 64) {
            throw new IllegalArgumentException("SHA-256 hex must be 64 characters, got: " + clean.length());
        }
        byte[] out = new byte[32];
        for (int i = 0; i < 32; i++) {
            int hi = Character.digit(clean.charAt(i * 2), 16);
            int lo = Character.digit(clean.charAt(i * 2 + 1), 16);
            if (hi == -1 || lo == -1) {
                throw new IllegalArgumentException("Invalid hex character in hash.");
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    public static long exactPow(long base, int exp) {
        long result = 1L;
        for (int i = 0; i < exp; i++) {
            result = Math.multiplyExact(result, base);
        }
        return result;
    }
}