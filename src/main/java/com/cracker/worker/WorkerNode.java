package com.cracker.worker;

import com.cracker.common.HashUtils;
import com.cracker.engine.LocalCrackerEngine;
import com.cracker.common.Protocol;
import com.cracker.common.SearchResult;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class WorkerNode {

    private static final long HEARTBEAT_INTERVAL_MS = 2_000L;
    private static final int  CONNECT_TIMEOUT_MS    = 3_000;
    private static final int  READ_TIMEOUT_MS       = 7_000;
    private static final long RECONNECT_DELAY_MS    = 2_000L;
    private static final int  MAX_RECONNECT_RETRIES = 15;

    private final String masterHost;
    private final int port;
    private final String workerName;
    private final int threads;

    public WorkerNode(String masterHost, int port, String workerName, int threads) {
        this.masterHost = masterHost;
        this.port = port;
        this.workerName = workerName;
        this.threads = threads;
    }

    public void start() throws Exception {
        ExecutorService taskRunner = Executors.newSingleThreadExecutor();
        boolean shouldStop = false;
        int consecutiveFailures = 0;

        try (LocalCrackerEngine engine = new LocalCrackerEngine(threads)) {

            while (!shouldStop) {
                ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor();
                AtomicReference<AtomicBoolean> currentCancelFlag = new AtomicReference<>(null);
                AtomicReference<Future<?>> currentTaskFuture = new AtomicReference<>(null);
                AtomicBoolean connectionAlive = new AtomicBoolean(true);

                try (Socket socket = new Socket()) {
                    System.out.printf("[Worker %s] Connecting to %s:%d (%d threads)...%n",
                            workerName, masterHost, port, threads);

                    socket.connect(new InetSocketAddress(masterHost, port), CONNECT_TIMEOUT_MS);
                    socket.setSoTimeout(READ_TIMEOUT_MS);

                    try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                         PrintWriter out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {

                        consecutiveFailures = 0; // الاتصال نجح -> صفّر عداد الفشل
                        System.out.printf("[Worker %s] Connected! Registering with Master...%n", workerName);

                        synchronized (out) {
                            out.println(Protocol.buildRegister(workerName, threads));
                        }

                        heartbeatScheduler.scheduleAtFixedRate(() -> {
                            if (connectionAlive.get()) {
                                synchronized (out) {
                                    out.println(Protocol.buildHeartbeat());
                                }
                            }
                        }, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);

                        String line;
                        while ((line = in.readLine()) != null) {
                            String[] parts = Protocol.parse(line);
                            String cmd = parts[0];

                            if (Protocol.CMD_HEARTBEAT.equals(cmd)) {
                                continue;

                            } else if (Protocol.CMD_TASK.equals(cmd)) {
                                Protocol.TaskPayload task = Protocol.parseTask(parts);
                                AtomicBoolean cancelFlag = new AtomicBoolean(false);
                                currentCancelFlag.set(cancelFlag);

                                Future<?> future = taskRunner.submit(() -> {
                                    try {
                                        byte[] targetBytes = HashUtils.hexToBytes(task.targetHashHex());
                                        SearchResult res = engine.searchRange(
                                                task.startIndex(),
                                                task.endIndex(),
                                                targetBytes,
                                                task.charset(),
                                                task.passwordLength(),
                                                cancelFlag
                                        );

                                        if (!connectionAlive.get()) {
                                            System.out.printf("[Worker %s] Discarded stale task #%d due to disconnect.%n",
                                                    workerName, task.taskId());
                                            return;
                                        }

                                        if (res.found()) {
                                            System.out.printf("[Worker %s] FOUND on task #%d -> \"%s\" (%,.0f H/s)%n",
                                                    workerName, task.taskId(), res.password(), res.hashesPerSecond());
                                            synchronized (out) {
                                                out.println(Protocol.buildFound(task.taskId(), res.password(), res.hashesChecked()));
                                            }
                                        } else {
                                            System.out.printf("[Worker %s] Finished task #%d [%d..%d) | %,d hashes | %,.0f H/s%s%n",
                                                    workerName, task.taskId(), task.startIndex(), task.endIndex(),
                                                    res.hashesChecked(), res.hashesPerSecond(),
                                                    cancelFlag.get() ? " (ABORTED)" : "");
                                            synchronized (out) {
                                                out.println(Protocol.buildDone(task.taskId(), res.hashesChecked()));
                                            }
                                        }
                                    } catch (Exception e) {
                                        System.err.printf("[Worker %s] Error on task #%d: %s%n",
                                                workerName, task.taskId(), e.getMessage());
                                    }
                                });
                                currentTaskFuture.set(future);

                            } else if (Protocol.CMD_ABORT.equals(cmd)) {
                            System.out.printf("[Worker %s] ABORT received! Stopping current task and waiting for next job...%n", workerName);
                            cancelCurrentTask(currentCancelFlag, currentTaskFuture);

                        } else if (Protocol.CMD_NO_WORK.equals(cmd)) {
                            System.out.printf("[Worker %s] Master signaled NO_WORK (All tests finished). Shutting down.%n", workerName);
                            cancelCurrentTask(currentCancelFlag, currentTaskFuture);
                            shouldStop = true;
                            break;
                        }
                        }

                        if (!shouldStop) {
                            connectionAlive.set(false);
                            cancelCurrentTask(currentCancelFlag, currentTaskFuture);
                            throw new RuntimeException("Connection closed by Master");
                        }
                    }

                } catch (Exception e) {
                    connectionAlive.set(false);
                    cancelCurrentTask(currentCancelFlag, currentTaskFuture);

                    if (!shouldStop) {
                        consecutiveFailures++;
                        if (consecutiveFailures > MAX_RECONNECT_RETRIES) {
                            System.err.printf("[Worker %s] Could not reconnect after %d attempts. Giving up.%n",
                                    workerName, MAX_RECONNECT_RETRIES);
                            break;
                        }
                        System.err.printf("[Worker %s] Connection lost (%s). Reconnecting in %ds (attempt %d/%d)...%n",
                                workerName, e.getMessage(), RECONNECT_DELAY_MS / 1000,
                                consecutiveFailures, MAX_RECONNECT_RETRIES);
                        Thread.sleep(RECONNECT_DELAY_MS);
                    }
                } finally {
                    heartbeatScheduler.shutdownNow();
                }
            }

        } finally {
            taskRunner.shutdownNow();
            System.out.printf("[Worker %s] Disconnected and shut down cleanly.%n", workerName);
        }
    }

    private static void cancelCurrentTask(
            AtomicReference<AtomicBoolean> flagRef,
            AtomicReference<Future<?>> futureRef
    ) {
        AtomicBoolean flag = flagRef.get();
        if (flag != null) {
            flag.set(true);
        }
        Future<?> future = futureRef.get();
        if (future != null) {
            try {
                future.get(2, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
    }

    public static void main(String[] args) throws Exception {
        // args: <masterHost> [port] [workerName] [threads]
        String host = (args.length >= 1) ? args[0] : "127.0.0.1";
        int port = (args.length >= 2) ? Integer.parseInt(args[1]) : Protocol.DEFAULT_PORT;
        String defaultName = InetAddress.getLocalHost().getHostName();
        String name = (args.length >= 3) ? args[2] : defaultName;
        int threads = (args.length >= 4) ? Integer.parseInt(args[3]) : Runtime.getRuntime().availableProcessors();

        WorkerNode worker = new WorkerNode(host, port, name, threads);
        worker.start();
    }
}