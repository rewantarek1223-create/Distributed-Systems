package com.cracker.common;

public final class Protocol {

    public static final int DEFAULT_PORT = 5050;
    public static final String DELIMITER = " ";

    // أوامر البروتوكول (Constants عشان نمنع الأخطاء الإملائية)
    public static final String CMD_REGISTER = "REGISTER";
    public static final String CMD_TASK     = "TASK";
    public static final String CMD_DONE     = "DONE";
    public static final String CMD_FOUND    = "FOUND";
    public static final String CMD_ABORT    = "ABORT";
    public static final String CMD_NO_WORK  = "NO_WORK";
    public static final String CMD_HEARTBEAT = "HEARTBEAT";

    // Constructor خاص عشان محدش يعمل new Protocol()
    private Protocol() {
    }

    // صندوق بيانات منظم لرسالة الـ TASK بعد ما نفكها
    public record TaskPayload(
            long taskId,
            long startIndex,
            long endIndex,
            String targetHashHex,
            String charset,
            int passwordLength
    ) {
    }

    // ================= 1. دوال البناء (Encoding: بيانات -> سطر نصي) =================

    public static String buildRegister(String workerName, int cores) {
        String safeName = (workerName == null || workerName.isBlank())
                ? "worker"
                : workerName.trim().replaceAll("\\s+", "_");
        return String.join(DELIMITER, CMD_REGISTER, safeName, Integer.toString(cores));
    }

    public static String buildTask(
            long taskId,
            long startIndex,
            long endIndex,
            String targetHashHex,
            String charset,
            int passwordLength
    ) {
        return String.join(DELIMITER,
                CMD_TASK,
                Long.toString(taskId),
                Long.toString(startIndex),
                Long.toString(endIndex),
                targetHashHex,
                charset,
                Integer.toString(passwordLength)
        );
    }

    public static String buildDone(long taskId, long hashesChecked) {
        return String.join(DELIMITER,
                CMD_DONE,
                Long.toString(taskId),
                Long.toString(hashesChecked)
        );
    }

    public static String buildFound(long taskId, String password, long hashesChecked) {
        return String.join(DELIMITER,
                CMD_FOUND,
                Long.toString(taskId),
                password,
                Long.toString(hashesChecked)
        );
    }

    public static String buildAbort() {
        return CMD_ABORT;
    }

    public static String buildNoWork() {
        return CMD_NO_WORK;
    }

    public static String buildHeartbeat() {
        return CMD_HEARTBEAT;
    }

    // ================= 2. دوال التفكيك (Decoding: سطر نصي -> بيانات) =================

    public static String[] parse(String rawLine) {
        if (rawLine == null || rawLine.isBlank()) {
            throw new IllegalArgumentException("Empty protocol message");
        }
        return rawLine.trim().split("\\s+");
    }

    public static TaskPayload parseTask(String[] parts) {
        if (parts.length != 7 || !CMD_TASK.equals(parts[0])) {
            throw new IllegalArgumentException("Invalid TASK message: " + String.join(" ", parts));
        }
        return new TaskPayload(
                Long.parseLong(parts[1]),
                Long.parseLong(parts[2]),
                Long.parseLong(parts[3]),
                parts[4],
                parts[5],
                Integer.parseInt(parts[6])
        );
    }
}
