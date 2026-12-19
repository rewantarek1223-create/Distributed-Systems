package com.cracker.common;

public record SearchResult(String password, long hashesChecked, long elapsedNanos) {

    public boolean found() {
        return password != null;
    }

    public double elapsedSeconds() {
        return elapsedNanos / 1_000_000_000.0;
    }

    public double hashesPerSecond() {
        return elapsedNanos == 0 ? 0.0 : (hashesChecked * 1_000_000_000.0) / elapsedNanos;
    }
}