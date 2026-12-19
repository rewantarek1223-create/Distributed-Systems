package com.cracker.engine;

import com.cracker.common.SearchResult;

import java.nio.charset.StandardCharsets;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

public class LocalCrackerEngine implements AutoCloseable {

    private final int threadCount;
    private final ExecutorService pool;

    public LocalCrackerEngine(int threadCount) {
        this.threadCount = Math.max(1, threadCount);
        this.pool = Executors.newFixedThreadPool(this.threadCount);
    }

    public SearchResult searchRange(
            long startIndex,
            long endIndex,
            byte[] targetHash,
            String charset,
            int passwordLength,
            AtomicBoolean cancelFlag
    ) throws InterruptedException, ExecutionException {

        long startTime = System.nanoTime();
        long total = endIndex - startIndex;
        if (total <= 0) {
            return new SearchResult(null, 0, 0);
        }

        byte[] charsetBytes = charset.getBytes(StandardCharsets.US_ASCII);
        LongAdder totalHashes = new LongAdder();
        List<Future<String>> futures = new ArrayList<>(threadCount);

        long baseSlice = total / threadCount;
        long remainder = total % threadCount;
        long cursor = startIndex;

        for (int t = 0; t < threadCount; t++) {
            long sliceSize = baseSlice + (t < remainder ? 1 : 0);
            if (sliceSize == 0) {
                break;
            }
            final long sliceStart = cursor;
            final long sliceEnd = cursor + sliceSize;
            cursor = sliceEnd;

            futures.add(pool.submit(() -> searchSlice(
                    sliceStart, sliceEnd, targetHash, charsetBytes, passwordLength, cancelFlag, totalHashes
            )));
        }

        String foundPassword = null;
        for (Future<String> future : futures) {
            String res = future.get();
            if (res != null) {
                foundPassword = res;
            }
        }

        long elapsed = System.nanoTime() - startTime;
        return new SearchResult(foundPassword, totalHashes.sum(), elapsed);
    }

    private String searchSlice(
            long sliceStart,
            long sliceEnd,
            byte[] targetHash,
            byte[] charsetBytes,
            int length,
            AtomicBoolean cancelFlag,
            LongAdder totalHashes
    ) throws NoSuchAlgorithmException, DigestException {


        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] digestBuf = new byte[32];

        int base = charsetBytes.length;
        int[] digits = new int[length];
        byte[] candidate = new byte[length];


        long temp = sliceStart;
        for (int pos = length - 1; pos >= 0; pos--) {
            int d = (int) (temp % base);
            digits[pos] = d;
            candidate[pos] = charsetBytes[d];
            temp /= base;
        }

        long count = sliceEnd - sliceStart;
        long localChecked = 0;

        for (long i = 0; i < count; i++) {
            // فحص الإلغاء كل 4096 هاش (زمن استجابة أقل من 1ms بدون إبطاء)
            if ((i & 4095L) == 0 && cancelFlag.get()) {
                break;
            }

            md.update(candidate);
            md.digest(digestBuf, 0, 32);
            localChecked++;

            if (Arrays.equals(digestBuf, targetHash)) {
                cancelFlag.set(true);
                totalHashes.add(localChecked);
                return new String(candidate, StandardCharsets.US_ASCII);
            }

            if (i + 1 < count) {
                for (int pos = length - 1; pos >= 0; pos--) {
                    int next = digits[pos] + 1;
                    if (next < base) {
                        digits[pos] = next;
                        candidate[pos] = charsetBytes[next];
                        break;
                    } else {
                        digits[pos] = 0;
                        candidate[pos] = charsetBytes[0];
                    }
                }
            }
        }

        totalHashes.add(localChecked);
        return null;
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }
}