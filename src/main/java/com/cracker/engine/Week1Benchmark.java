package com.cracker.engine;

import com.cracker.common.HashUtils;
import com.cracker.common.SearchResult;

import java.util.concurrent.atomic.AtomicBoolean;

public class Week1Benchmark {

    public static void main(String[] args) throws Exception {
        String charset = HashUtils.DEFAULT_CHARSET;
        int length = 5;
        long totalSpace = HashUtils.exactPow(charset.length(), length);
        int allCores = Runtime.getRuntime().availableProcessors();

        System.out.printf("Charset N=%d, Length L=%d, Keyspace=%,d%n", charset.length(), length, totalSpace);
        System.out.printf("Available Logical Processors: %d%n%n", allCores);

        record TestVector(String name, String hash, String expected, int length) {}

        TestVector[] testVectors = {
                new TestVector("Lower bound",    "ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2", "aaaaa",     5),
                new TestVector("Medium run",     "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f", "z9x2a",     5),
                new TestVector("Upper bound",    "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145", "99999",     5),
                new TestVector("Exhaustion",     "0000000000000000000000000000000000000000000000000000000000000000", "NOT_FOUND", 5),
                new TestVector("Cluster Stress", "937377f056160fc4b15e0b770c67136a5f03c15205b4d3bf918268fefa2c6d0a", "999999",    6)
        };

        System.out.println("=== Standard Test Vectors ===");
        try (LocalCrackerEngine engine = new LocalCrackerEngine(allCores)) {
            for (TestVector tv : testVectors) {
                long space = HashUtils.exactPow(charset.length(), tv.length());
                byte[] target = HashUtils.hexToBytes(tv.hash());
                SearchResult res = engine.searchRange(0, space, target, charset, tv.length(), new AtomicBoolean(false));
                String actual = res.found() ? res.password() : "NOT_FOUND";
                boolean pass = actual.equals(tv.expected());
                System.out.printf("[%s] %-14s (L=%d) -> Expected: %-9s | Actual: %-9s | Time: %.3fs | Speed: %,.0f H/s%n",
                        pass ? "PASS" : "FAIL", tv.name(), tv.length(), tv.expected(), actual,
                        res.elapsedSeconds(), res.hashesPerSecond());
            }
        }
        // 2) Benchmark عادل (1 Thread vs All Cores) على Exhaustion لضمان تساوي عدد الهاشات 100%
        System.out.println("\n=== Local Speedup Benchmark (Full Keyspace Exhaustion) ===");
        byte[] exhaustionTarget = HashUtils.hexToBytes("0000000000000000000000000000000000000000000000000000000000000000");

        // Warmup خفيف للـ JIT Compiler
        try (LocalCrackerEngine warmup = new LocalCrackerEngine(allCores)) {
            warmup.searchRange(0, 2_000_000, exhaustionTarget, charset, length, new AtomicBoolean(false));
        }

        SearchResult singleThread;
        try (LocalCrackerEngine engine1 = new LocalCrackerEngine(1)) {
            singleThread = engine1.searchRange(0, totalSpace, exhaustionTarget, charset, length, new AtomicBoolean(false));
        }

        SearchResult multiThread;
        try (LocalCrackerEngine engineN = new LocalCrackerEngine(allCores)) {
            multiThread = engineN.searchRange(0, totalSpace, exhaustionTarget, charset, length, new AtomicBoolean(false));
        }

        double speedup = singleThread.elapsedSeconds() / multiThread.elapsedSeconds();
        System.out.printf("1 Thread   : %.3fs | %,.0f H/s%n", singleThread.elapsedSeconds(), singleThread.hashesPerSecond());
        System.out.printf("%d Threads : %.3fs | %,.0f H/s%n", allCores, multiThread.elapsedSeconds(), multiThread.hashesPerSecond());
        System.out.printf("Speedup    : %.2fx%n", speedup);
    }
}