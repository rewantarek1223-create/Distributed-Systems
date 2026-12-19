package com.cracker.coordinator;

import com.cracker.common.HashUtils;
import com.cracker.common.Protocol;
import com.cracker.web.MobileWebSocketServer;
import com.cracker.web.DashBoardServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

public class MasterNodeGUI {

    private static final long HEARTBEAT_TIMEOUT_MS = 6_000L;
    private static final long LEASE_TIMEOUT_MS     = 15_000L;
    private static final long WATCHDOG_INTERVAL_MS = 1_000L;
    private static final long MOBILE_CHUNK_SIZE    = 250_000L; // شريحة أخف للموبايل عشان ميعملش Lease Timeout
    private static final int  MAX_EVENTS           = 50;
    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    public record TestCase(String name, String targetHashHex, String expected, int passwordLength, long desktopChunkSize) {
    }

    private static class TestOutcome {
        final TestCase test;
        volatile String status = "PENDING"; // PENDING, RUNNING, PASS, FAIL
        volatile String actual = "";
        volatile String winner = "";
        volatile double timeSeconds = 0.0;
        volatile double speed = 0.0;

        TestOutcome(TestCase test) {
            this.test = test;
        }
    }

    private record TaskSpec(long taskId, int jobId, long startIndex, long endIndex, int attempt) {
    }

    private static class TaskLease {
        final TaskSpec spec;
        final WorkerSession session;
        final Socket ownerSocket;
        final long assignedAtMillis;

        TaskLease(TaskSpec spec, WorkerSession session, Socket ownerSocket, long assignedAtMillis) {
            this.spec = spec;
            this.session = session;
            this.ownerSocket = ownerSocket;
            this.assignedAtMillis = assignedAtMillis;
        }
    }

    private static class WorkerSession {
        volatile String workerName;
        final LongAdder hashes = new LongAdder();
        final AtomicInteger chunksDone = new AtomicInteger(0);
        final AtomicInteger tasksFailed = new AtomicInteger(0);
        final AtomicInteger reconnectCount = new AtomicInteger(0);

        volatile Socket socket;
        volatile Consumer<String> sender;
        volatile String ip;
        volatile int cores;
        volatile boolean mobile;
        volatile boolean alive = true;
        volatile long lastHeartbeatMillis = System.currentTimeMillis();
        volatile String currentTaskDesc = "IDLE";
        TaskLease currentLease = null;

        WorkerSession(Socket socket, Consumer<String> sender, String workerName, int cores, boolean mobile) {
            this.workerName = workerName;
            this.socket = socket;
            this.sender = sender;
            this.ip = socket.getInetAddress().getHostAddress();
            this.cores = cores;
            this.mobile = mobile;
        }

        synchronized void reattach(Socket newSocket, Consumer<String> newSender,String newName, int newCores, boolean isMobile) {
            this.workerName = newName;
            this.socket = newSocket;
            this.sender = newSender;
            this.ip = newSocket.getInetAddress().getHostAddress();
            this.cores = newCores;
            this.mobile = isMobile;
            this.alive = true;
            this.currentTaskDesc = "IDLE";
            this.lastHeartbeatMillis = System.currentTimeMillis();
            this.reconnectCount.incrementAndGet();
        }

        void touchHeartbeat() {
            this.lastHeartbeatMillis = System.currentTimeMillis();
        }

        synchronized void send(String msg) {
            if (sender != null) {
                sender.accept(msg);
            }
        }

        void closeQuietly() {
            closeSocketQuietly(this.socket);
        }
    }

    private final int tcpPort;
    private final int dashboardPort;
    private final int wsPort;
    private final String charset;
    private final List<TestCase> testSuite;
    private final List<TestOutcome> outcomes = new ArrayList<>();

    private volatile int currentTestIndex = 0;
    private volatile int currentJobId = 0;
    private volatile TestCase activeTest;
    private volatile long totalSpace;

    private final AtomicLong nextIndex = new AtomicLong(0);
    private final AtomicLong taskIdGen = new AtomicLong(1);
    private final AtomicBoolean startTriggered = new AtomicBoolean(false);
    private final AtomicBoolean suiteStarted = new AtomicBoolean(false);
    private final AtomicBoolean suiteFinished = new AtomicBoolean(false);
    private final AtomicBoolean jobFinished = new AtomicBoolean(false);
    private final AtomicReference<String> foundPassword = new AtomicReference<>(null);
    private final AtomicReference<String> winnerWorker = new AtomicReference<>(null);
    private final LongAdder currentJobHashes = new LongAdder();
    private final AtomicInteger requeuedTasksCount = new AtomicInteger(0);

    private final CountDownLatch startLatch = new CountDownLatch(1);
    private volatile CountDownLatch jobDoneLatch = new CountDownLatch(1);
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    private final CopyOnWriteArrayList<WorkerSession> sessions = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, WorkerSession> sessionsByKey = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<TaskSpec> retryQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentHashMap<Long, TaskLease> inFlightTasks = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<String> eventLog = new ConcurrentLinkedDeque<>();
    private final Object schedulerLock = new Object();

    private volatile long startTimeNanos;
    private volatile long finishTimeNanos;
    private volatile long finishTimeMillis;

    public MasterNodeGUI(int tcpPort, int dashboardPort, int wsPort, String charset, List<TestCase> testSuite) {
        this.tcpPort = tcpPort;
        this.dashboardPort = dashboardPort;
        this.wsPort = wsPort;
        this.charset = charset;
        this.testSuite = testSuite;
        for (TestCase tc : testSuite) {
            outcomes.add(new TestOutcome(tc));
        }
        this.activeTest = testSuite.get(0);
        this.totalSpace = HashUtils.exactPow(charset.length(), activeTest.passwordLength());
    }

    private static void closeSocketQuietly(Socket s) {
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void logEvent(String msg, boolean isError) {
        String stamped = "[" + LocalTime.now().format(TIME_FMT) + "] " + msg;
        eventLog.addFirst(stamped);
        while (eventLog.size() > MAX_EVENTS) {
            eventLog.pollLast();
        }
        if (isError) {
            System.err.println("[Master] " + msg);
        } else {
            System.out.println("[Master] " + msg);
        }
    }

    public void triggerStart() {
        if (!startTriggered.compareAndSet(false, true)) {
            return;
        }
        for (WorkerSession s : sessions) {
            s.touchHeartbeat();
        }
        long aliveCount = sessions.stream().filter(s -> s.alive).count();
        logEvent("Starting Test Suite (" + testSuite.size() + " tests) across " + aliveCount + " worker(s)...", false);
        suiteStarted.set(true);
        startLatch.countDown();
    }

    public void start() throws Exception {
        ExecutorService clientHandlers = Executors.newCachedThreadPool();
        ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor();
        DashBoardServer dashboard = new DashBoardServer(dashboardPort, wsPort, this::buildStatusJson, this::triggerStart);
        MobileWebSocketServer wsServer = new MobileWebSocketServer(wsPort, this::handleMobileWorker);

        dashboard.start();
        wsServer.start();

        try (ServerSocket serverSocket = new ServerSocket(tcpPort)) {
            System.out.println("==========================================");
            System.out.println("  MASTER NODE (SUITE + MOBILE WS + GUI)");
            System.out.println("==========================================");
            System.out.printf("Desktop TCP Port : %d%n", tcpPort);
            System.out.printf("Mobile WS Port   : %d%n", wsPort);
            System.out.printf("Web Dashboard    : http://localhost:%d%n", dashboardPort);
            printLocalIPs(dashboardPort);
            System.out.printf("Loaded Test Suite: %d test cases (L=5 & L=6 Cluster Stress)%n", testSuite.size());
            System.out.printf("Fault Tolerance  : Heartbeat=%ds | Lease=%ds%n",
                    HEARTBEAT_TIMEOUT_MS / 1000, LEASE_TIMEOUT_MS / 1000);
            System.out.println("------------------------------------------");
            System.out.println("Connect Desktop Workers & Mobile Phones (/mobile)...");
            System.out.println(">>> Press ENTER here OR click 'Start Test Suite' in the browser <<<");
            System.out.println();

            logEvent("Master ready | TCP:" + tcpPort + " | Web:" + dashboardPort + " | MobileWS:" + wsPort, false);

            Thread consoleThread = new Thread(() -> {
                try {
                    BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
                    while (console.readLine() != null) {
                        if (!suiteStarted.get()) {
                            triggerStart();
                        } else if (suiteFinished.get()) {
                            shutdownLatch.countDown();
                            break;
                        }
                    }
                } catch (IOException ignored) {
                } finally {
                    if (!suiteStarted.get()) triggerStart();
                    shutdownLatch.countDown();
                }
            }, "master-console-thread");
            consoleThread.setDaemon(true);
            consoleThread.start();

            Thread acceptThread = new Thread(() -> {
                while (!serverSocket.isClosed() && !suiteFinished.get()) {
                    try {
                        Socket clientSocket = serverSocket.accept();
                        clientHandlers.submit(() -> handleTcpWorker(clientSocket));
                    } catch (IOException e) {
                        if (!serverSocket.isClosed()) {
                            logEvent("Accept error: " + e.getMessage(), true);
                        }
                    }
                }
            }, "master-accept-thread");
            acceptThread.setDaemon(true);
            acceptThread.start();

            startLatch.await();

            watchdog.scheduleAtFixedRate(
                    this::runWatchdogCheck,
                    WATCHDOG_INTERVAL_MS,
                    WATCHDOG_INTERVAL_MS,
                    TimeUnit.MILLISECONDS
            );

            // تشغيل الـ Test Cases ورا بعض
            for (int i = 0; i < testSuite.size(); i++) {
                runSingleTestCase(i);
                if (i + 1 < testSuite.size()) {
                    Thread.sleep(1_500); // استراحة بسيطة عشان النتيجة تبان بوضوح والـ ABORT يوصل للكل
                }
            }

            finishTimeMillis = System.currentTimeMillis();
            suiteFinished.set(true);
            broadcastNoWork();
            Thread.sleep(300);

            printSuiteSummary();
            System.out.printf("%nDashboard is still live at http://localhost:%d — Press ENTER to shut down.%n", dashboardPort);
            shutdownLatch.await();

        } finally {
            watchdog.shutdownNow();
            wsServer.stop();
            dashboard.stop();
            for (WorkerSession s : sessions) {
                s.closeQuietly();
            }
            clientHandlers.shutdownNow();
        }
    }

    private void runSingleTestCase(int index) throws InterruptedException {
        TestCase tc = testSuite.get(index);
        TestOutcome outcome = outcomes.get(index);

        synchronized (schedulerLock) {
            currentTestIndex = index;
            currentJobId = index + 1;
            activeTest = tc;
            totalSpace = HashUtils.exactPow(charset.length(), tc.passwordLength());

            inFlightTasks.clear();
            retryQueue.clear();
            nextIndex.set(0);
            currentJobHashes.reset();
            foundPassword.set(null);
            winnerWorker.set(null);
            jobFinished.set(false);
            jobDoneLatch = new CountDownLatch(1);

            for (WorkerSession s : sessions) {
                if (s.alive) {
                    s.currentLease = null;
                    s.currentTaskDesc = "IDLE";
                    s.touchHeartbeat();
                }
            }
            outcome.status = "RUNNING";
            startTimeNanos = System.nanoTime();
        }

        logEvent("=== Running Test " + (index + 1) + "/" + testSuite.size() + ": " + tc.name()
                + " (L=" + tc.passwordLength() + ", space=" + String.format("%,d", totalSpace) + ") ===", false);

        dispatchToIdleWorkers();

        jobDoneLatch.await();

        double elapsedSec = Math.max(0.0001, (finishTimeNanos - startTimeNanos) / 1_000_000_000.0);
        long hashes = currentJobHashes.sum();
        double speed = hashes / elapsedSec;
        String actual = (foundPassword.get() != null) ? foundPassword.get() : "NOT_FOUND";
        boolean pass = actual.equals(tc.expected());

        outcome.actual = actual;
        outcome.winner = (winnerWorker.get() != null) ? winnerWorker.get() : "-";
        outcome.timeSeconds = elapsedSec;
        outcome.speed = speed;
        outcome.status = pass ? "PASS" : "FAIL";

        logEvent(String.format("[%s] %s -> Expected: %s | Actual: %s | Time: %.3fs | Speed: %,.0f H/s",
                outcome.status, tc.name(), tc.expected(), actual, elapsedSec, speed), !pass);
    }

    private void handleTcpWorker(Socket socket) {
        WorkerSession session = null;
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {

            String firstLine = in.readLine();
            if (firstLine == null) return;

            session = registerWorker(socket, out::println, firstLine, false);
            if (session == null) return;

            String line;
            while ((line = in.readLine()) != null) {
                if (session.socket != socket) break;
                processWorkerMessage(session, socket, line);
            }
        } catch (Exception e) {
            if (!suiteFinished.get() && session != null && session.alive && session.socket == socket) {
                logEvent("! Connection lost with " + session.workerName + ": " + e.getMessage(), true);
            }
        } finally {
            if (session != null) {
                handleWorkerFailure(session, socket, "Disconnected");
            }
            closeSocketQuietly(socket);
        }
    }

    private void handleMobileWorker(MobileWebSocketServer.WebSocketConnection conn) {
        Socket socket = conn.getSocket();
        WorkerSession session = null;
        try {
            String firstLine = conn.readText();
            if (firstLine == null) return;

            session = registerWorker(socket, conn::sendText, firstLine, true);
            if (session == null) return;

            String line;
            while ((line = conn.readText()) != null) {
                if (session.socket != socket) break;
                processWorkerMessage(session, socket, line);
            }
        } catch (Exception e) {
            if (!suiteFinished.get() && session != null && session.alive && session.socket == socket) {
                logEvent("! Mobile connection lost with " + session.workerName + ": " + e.getMessage(), true);
            }
        } finally {
            if (session != null) {
                handleWorkerFailure(session, socket, "Mobile Disconnected");
            }
            conn.closeQuietly();
        }
    }

    private WorkerSession registerWorker(Socket socket, Consumer<String> sender, String firstLine, boolean isMobile) {
        String[] regParts = Protocol.parse(firstLine);
        if (regParts.length != 3 || !Protocol.CMD_REGISTER.equals(regParts[0])) {
            logEvent("Rejected invalid registration: " + firstLine, true);
            return null;
        }

        String workerName = regParts[1];
        int cores = Integer.parseInt(regParts[2]);
        String ip = socket.getInetAddress().getHostAddress();
        boolean isLoopback = socket.getInetAddress().isLoopbackAddress();
        String sessionKey = isLoopback
                ? ("LOCAL|" + (isMobile ? "MOBILE|" : "DESKTOP|") + workerName)
                : (ip + "|" + (isMobile ? "MOBILE" : "DESKTOP"));

        WorkerSession session;
        boolean isReconnect = false;
        String previousName = null;
        Socket oldSocketToClose = null;
        TaskSpec requeuedOnReconnect = null;

        synchronized (schedulerLock) {
            WorkerSession existing = sessionsByKey.get(sessionKey);
            if (existing != null) {
                isReconnect = true;
                session = existing;
                previousName = session.workerName;
                oldSocketToClose = session.socket;

                if (session.currentLease != null) {
                    TaskLease lostLease = session.currentLease;
                    session.currentLease = null;
                    if (lostLease.spec.jobId() == currentJobId && inFlightTasks.remove(lostLease.spec.taskId(), lostLease)) {
                        session.tasksFailed.incrementAndGet();
                        requeuedOnReconnect = new TaskSpec(
                                lostLease.spec.taskId(), lostLease.spec.jobId(),
                                lostLease.spec.startIndex(), lostLease.spec.endIndex(),
                                lostLease.spec.attempt() + 1
                        );
                        retryQueue.offer(requeuedOnReconnect);
                        requeuedTasksCount.incrementAndGet();
                    }
                }
                session.reattach(socket, sender, workerName, cores, isMobile);
            } else {
                session = new WorkerSession(socket, sender, workerName, cores, isMobile);
                sessionsByKey.put(sessionKey, session);
                sessions.add(session);
            }
        }

        if (oldSocketToClose != null && oldSocketToClose != socket) {
            closeSocketQuietly(oldSocketToClose);
        }

        String tag = isMobile ? "[MOBILE] " : "";
        if (isReconnect) {
            String renameInfo = (previousName != null && !previousName.equals(workerName))
                    ? " (renamed " + previousName + " -> " + workerName + ")"
                    : "";
            logEvent("~ " + tag + "Worker reconnected: " + workerName + renameInfo + " (" + cores + " threads)", false);
            if (requeuedOnReconnect != null) {
                logEvent("! Re-queued interrupted task #" + requeuedOnReconnect.taskId() + " from " + workerName, true);
            }
        } else {
            logEvent("+ " + tag + "Worker connected: " + workerName + " (" + cores + " threads) from " + session.ip, false);
        }

        if (suiteStarted.get() && !suiteFinished.get() && !jobFinished.get()) {
            assignNextTask(session);
        }
        return session;
    }

    private void processWorkerMessage(WorkerSession session, Socket socket, String line) {
        session.touchHeartbeat();
        String[] parts = Protocol.parse(line);
        String cmd = parts[0];

        if (Protocol.CMD_HEARTBEAT.equals(cmd)) {
            session.send(Protocol.buildHeartbeat());

        } else if (Protocol.CMD_DONE.equals(cmd)) {
            long taskId = Long.parseLong(parts[1]);
            long checked = Long.parseLong(parts[2]);

            boolean accepted;
            synchronized (schedulerLock) {
                TaskLease lease = inFlightTasks.get(taskId);
                if (lease != null && lease.session == session && lease.ownerSocket == socket
                        && lease.spec.jobId() == currentJobId) {
                    inFlightTasks.remove(taskId);
                    if (session.currentLease == lease) {
                        session.currentLease = null;
                        session.currentTaskDesc = "IDLE";
                    }
                    accepted = true;
                } else {
                    accepted = false;
                }
            }

            if (accepted) {
                currentJobHashes.add(checked);
                session.hashes.add(checked);
                session.chunksDone.incrementAndGet();
            }

            if (!jobFinished.get() && !suiteFinished.get()) {
                assignNextTask(session);
                checkExhaustion();
            }

        } else if (Protocol.CMD_FOUND.equals(cmd)) {
            long taskId = Long.parseLong(parts[1]);
            String password = parts[2];
            long checked = Long.parseLong(parts[3]);

            boolean validForCurrentJob;
            synchronized (schedulerLock) {
                TaskLease lease = inFlightTasks.get(taskId);
                validForCurrentJob = (lease != null && lease.spec.jobId() == currentJobId);
                if (validForCurrentJob && lease.session == session) {
                    inFlightTasks.remove(taskId);
                    if (session.currentLease == lease) {
                        session.currentLease = null;
                        session.currentTaskDesc = "WINNER";
                    }
                }
            }

            if (!validForCurrentJob) {
                return; // نتيجة متأخرة من اختبار فات
            }

            currentJobHashes.add(checked);
            session.hashes.add(checked);
            session.chunksDone.incrementAndGet();

            if (jobFinished.compareAndSet(false, true)) {
                finishTimeNanos = System.nanoTime();
                foundPassword.set(password);
                winnerWorker.set(session.workerName);
                logEvent("*** FOUND (" + activeTest.name() + ") by " + session.workerName + ": \"" + password + "\" ***", false);
                broadcastAbort(session);
                jobDoneLatch.countDown();
            }
        }
    }

    private void runWatchdogCheck() {
        if (suiteFinished.get() || !suiteStarted.get() || jobFinished.get()) {
            return;
        }

        long now = System.currentTimeMillis();

        for (WorkerSession s : sessions) {
            Socket timedOutSocket = null;
            synchronized (schedulerLock) {
                if (s.alive && (now - s.lastHeartbeatMillis) > HEARTBEAT_TIMEOUT_MS) {
                    timedOutSocket = s.socket;
                }
            }
            if (timedOutSocket != null) {
                handleWorkerFailure(s, timedOutSocket, "Heartbeat timeout (" + (HEARTBEAT_TIMEOUT_MS / 1000) + "s)");
                closeSocketQuietly(timedOutSocket);
            }
        }

        boolean anyRequeued = false;
        synchronized (schedulerLock) {
            for (TaskLease lease : inFlightTasks.values()) {
                if (lease.spec.jobId() == currentJobId && (now - lease.assignedAtMillis) > LEASE_TIMEOUT_MS) {
                    if (inFlightTasks.remove(lease.spec.taskId(), lease)) {
                        if (lease.session.currentLease == lease) {
                            lease.session.currentLease = null;
                            lease.session.currentTaskDesc = "IDLE";
                        }
                        lease.session.tasksFailed.incrementAndGet();
                        TaskSpec retrySpec = new TaskSpec(
                                lease.spec.taskId(), lease.spec.jobId(),
                                lease.spec.startIndex(), lease.spec.endIndex(),
                                lease.spec.attempt() + 1
                        );
                        retryQueue.offer(retrySpec);
                        requeuedTasksCount.incrementAndGet();
                        anyRequeued = true;

                        logEvent("! LEASE EXPIRED on task #" + retrySpec.taskId() + " from "
                                + lease.session.workerName + " -> Re-queued (attempt #" + retrySpec.attempt() + ")", true);
                    }
                }
            }
        }

        if (anyRequeued || !retryQueue.isEmpty()) {
            dispatchToIdleWorkers();
        }
        checkExhaustion();
    }

    private void handleWorkerFailure(WorkerSession session, Socket failedSocket, String reason) {
        if (suiteFinished.get()) {
            return;
        }

        boolean needDispatch = false;
        synchronized (schedulerLock) {
            if (session.socket != failedSocket || !session.alive) {
                return;
            }
            session.alive = false;
            session.currentTaskDesc = "DEAD";

            TaskLease lostLease = session.currentLease;
            session.currentLease = null;

            if (!jobFinished.get() && lostLease != null
                    && lostLease.spec.jobId() == currentJobId
                    && inFlightTasks.remove(lostLease.spec.taskId(), lostLease)) {
                session.tasksFailed.incrementAndGet();
                TaskSpec retrySpec = new TaskSpec(
                        lostLease.spec.taskId(), lostLease.spec.jobId(),
                        lostLease.spec.startIndex(), lostLease.spec.endIndex(),
                        lostLease.spec.attempt() + 1
                );
                retryQueue.offer(retrySpec);
                requeuedTasksCount.incrementAndGet();
                needDispatch = true;

                logEvent("! Worker " + session.workerName + " DEAD (" + reason + ") -> Re-queued task #"
                        + retrySpec.taskId() + " (attempt #" + retrySpec.attempt() + ")", true);
            } else {
                logEvent("! Worker " + session.workerName + " DEAD (" + reason + ")", true);
            }
        }

        if (needDispatch) {
            dispatchToIdleWorkers();
        }
        checkExhaustion();
    }

    private void dispatchToIdleWorkers() {
        for (WorkerSession s : sessions) {
            if (s.alive && !jobFinished.get() && !suiteFinished.get()) {
                assignNextTask(s);
            }
        }
    }

    private void assignNextTask(WorkerSession session) {
        TaskSpec spec;
        TestCase tc;
        synchronized (schedulerLock) {
            if (!session.alive || jobFinished.get() || suiteFinished.get() || session.currentLease != null) {
                return;
            }
            tc = activeTest;
            spec = retryQueue.poll();

            if (spec == null) {
                long step = session.mobile
                        ? Math.min(MOBILE_CHUNK_SIZE, tc.desktopChunkSize())
                        : tc.desktopChunkSize();
                long start = nextIndex.getAndAdd(step);
                if (start >= totalSpace) {
                    session.currentTaskDesc = "IDLE";
                    return;
                }
                long end = Math.min(start + step, totalSpace);
                spec = new TaskSpec(taskIdGen.getAndIncrement(), currentJobId, start, end, 1);
            }

            TaskLease lease = new TaskLease(spec, session, session.socket, System.currentTimeMillis());
            session.currentLease = lease;
            session.currentTaskDesc = "#" + spec.taskId() + (spec.attempt() > 1 ? " (retry #" + spec.attempt() + ")" : "");
            inFlightTasks.put(spec.taskId(), lease);
        }

        if (spec.attempt() > 1) {
            logEvent("-> Re-assigned task #" + spec.taskId() + " (attempt #" + spec.attempt() + ") to " + session.workerName, false);
        }

        session.send(Protocol.buildTask(
                spec.taskId(),
                spec.startIndex(),
                spec.endIndex(),
                tc.targetHashHex(),
                charset,
                tc.passwordLength()
        ));
    }

    private void checkExhaustion() {
        synchronized (schedulerLock) {
            if (!suiteStarted.get() || jobFinished.get() || suiteFinished.get()) {
                return;
            }
            if (nextIndex.get() >= totalSpace && retryQueue.isEmpty() && inFlightTasks.isEmpty()) {
                if (jobFinished.compareAndSet(false, true)) {
                    finishTimeNanos = System.nanoTime();
                    logEvent("Keyspace exhausted (" + activeTest.name() + ") -> NOT_FOUND.", false);
                    jobDoneLatch.countDown();
                }
            }
        }
    }

    private void broadcastAbort(WorkerSession winner) {
        String abortMsg = Protocol.buildAbort();
        for (WorkerSession s : sessions) {
            if (s != winner && s.alive) {
                s.currentTaskDesc = "ABORTED";
                s.send(abortMsg);
            }
        }
    }

    private void broadcastNoWork() {
        String noWorkMsg = Protocol.buildNoWork();
        for (WorkerSession s : sessions) {
            if (s.alive) {
                s.currentTaskDesc = "DONE";
                s.send(noWorkMsg);
            }
        }
    }

    public String buildStatusJson() {
        String state;
        if (!suiteStarted.get()) {
            state = "WAITING";
        } else if (suiteFinished.get()) {
            state = "SUITE_DONE";
        } else if (!jobFinished.get()) {
            state = "RUNNING";
        } else if (foundPassword.get() != null) {
            state = "FOUND";
        } else {
            state = "NOT_FOUND";
        }

        double elapsedSec = 0.0;
        if (suiteStarted.get() && startTimeNanos > 0) {
            long endNanos = (jobFinished.get() || suiteFinished.get()) ? finishTimeNanos : System.nanoTime();
            elapsedSec = Math.max(0.0, (endNanos - startTimeNanos) / 1_000_000_000.0);
        }

        TestCase tc = activeTest;
        long hashes = currentJobHashes.sum();
        double speed = elapsedSec > 0 ? hashes / elapsedSec : 0.0;
        double progress = totalSpace > 0 ? (hashes * 100.0) / totalSpace : 0.0;
        long refTimeMillis = suiteFinished.get() ? finishTimeMillis : System.currentTimeMillis();

        StringBuilder sb = new StringBuilder(2048);
        sb.append('{');
        sb.append("\"state\":\"").append(state).append("\",");
        sb.append("\"testIndex\":").append(currentTestIndex).append(',');
        sb.append("\"totalTests\":").append(testSuite.size()).append(',');
        sb.append("\"testName\":\"").append(escapeJson(tc.name())).append("\",");
        sb.append("\"targetHash\":\"").append(escapeJson(tc.targetHashHex())).append("\",");
        sb.append("\"passwordLength\":").append(tc.passwordLength()).append(',');
        sb.append("\"totalSpace\":").append(totalSpace).append(',');
        sb.append("\"foundPassword\":\"").append(escapeJson(foundPassword.get() == null ? "" : foundPassword.get())).append("\",");
        sb.append("\"winnerWorker\":\"").append(escapeJson(winnerWorker.get() == null ? "" : winnerWorker.get())).append("\",");
        sb.append("\"totalHashes\":").append(hashes).append(',');
        sb.append("\"elapsedSeconds\":").append(String.format(Locale.US, "%.3f", elapsedSec)).append(',');
        sb.append("\"clusterSpeed\":").append(String.format(Locale.US, "%.0f", speed)).append(',');
        sb.append("\"progressPercent\":").append(String.format(Locale.US, "%.2f", progress)).append(',');
        sb.append("\"requeuedTasks\":").append(requeuedTasksCount.get()).append(',');
        sb.append("\"inFlightTasks\":").append(inFlightTasks.size()).append(',');
        sb.append("\"retryQueueSize\":").append(retryQueue.size()).append(',');

        sb.append("\"suite\":[");
        for (int i = 0; i < outcomes.size(); i++) {
            if (i > 0) sb.append(',');
            TestOutcome o = outcomes.get(i);
            sb.append('{');
            sb.append("\"name\":\"").append(escapeJson(o.test.name())).append("\",");
            sb.append("\"length\":").append(o.test.passwordLength()).append(',');
            sb.append("\"expected\":\"").append(escapeJson(o.test.expected())).append("\",");
            sb.append("\"actual\":\"").append(escapeJson(o.actual)).append("\",");
            sb.append("\"winner\":\"").append(escapeJson(o.winner)).append("\",");
            sb.append("\"status\":\"").append(escapeJson(o.status)).append("\",");
            sb.append("\"timeSeconds\":").append(String.format(Locale.US, "%.3f", o.timeSeconds)).append(',');
            sb.append("\"speed\":").append(String.format(Locale.US, "%.0f", o.speed));
            sb.append('}');
        }
        sb.append("],");

        sb.append("\"workers\":[");
        boolean firstW = true;
        for (WorkerSession s : sessions) {
            if (!firstW) sb.append(',');
            firstW = false;
            long hbAgo = Math.max(0L, refTimeMillis - s.lastHeartbeatMillis);
            sb.append('{');
            sb.append("\"name\":\"").append(escapeJson(s.workerName)).append("\",");
            sb.append("\"ip\":\"").append(escapeJson(s.ip)).append("\",");
            sb.append("\"cores\":").append(s.cores).append(',');
            sb.append("\"mobile\":").append(s.mobile).append(',');
            sb.append("\"alive\":").append(s.alive).append(',');
            sb.append("\"chunksDone\":").append(s.chunksDone.get()).append(',');
            sb.append("\"tasksFailed\":").append(s.tasksFailed.get()).append(',');
            sb.append("\"reconnects\":").append(s.reconnectCount.get()).append(',');
            sb.append("\"hashes\":").append(s.hashes.sum()).append(',');
            sb.append("\"currentTask\":\"").append(escapeJson(s.currentTaskDesc)).append("\",");
            sb.append("\"lastHeartbeatMsAgo\":").append(hbAgo);
            sb.append('}');
        }
        sb.append("],");

        sb.append("\"events\":[");
        boolean firstE = true;
        for (String ev : eventLog) {
            if (!firstE) sb.append(',');
            firstE = false;
            sb.append('"').append(escapeJson(ev)).append('"');
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"'  -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default   -> out.append(c);
            }
        }
        return out.toString();
    }

    private void printSuiteSummary() {
        System.out.println("\n============================================================================================");
        System.out.println("                              CLUSTER TEST SUITE SUMMARY");
        System.out.println("============================================================================================");
        for (TestOutcome o : outcomes) {
            System.out.printf("[%s] %-14s (L=%d) | Exp: %-9s | Act: %-9s | Time: %6.3fs | Speed: %,12.0f H/s | Winner: %s%n",
                    o.status, o.test.name(), o.test.passwordLength(),
                    o.test.expected(), o.actual, o.timeSeconds, o.speed, o.winner);
        }
        System.out.println("--------------------------------------------------------------------------------------------");
        System.out.printf("Total Re-queued Tasks: %d%n", requeuedTasksCount.get());
        System.out.println("Per-Worker Cumulative Contribution:");
        for (WorkerSession s : sessions) {
            String status = s.alive ? "ONLINE" : "DEAD  ";
            String type = s.mobile ? "MOBILE " : "DESKTOP";
            System.out.printf("  - %-15s [%s] [%s] (%2d thr) | Done: %4d | Lost: %2d | Reconn: %d | Hashes: %,d%n",
                    s.workerName, type, status, s.cores, s.chunksDone.get(), s.tasksFailed.get(),
                    s.reconnectCount.get(), s.hashes.sum());
        }
        System.out.println("============================================================================================");
    }

    private static void printLocalIPs(int dashboardPort) {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces.hasMoreElements()) {
                NetworkInterface ni = interfaces.nextElement();
                if (!ni.isUp() || ni.isLoopback()) continue;
                Enumeration<InetAddress> addrs = ni.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address) {
                        System.out.printf("Master IP        : %s  (%s)%n", addr.getHostAddress(), ni.getDisplayName());
                        System.out.printf("  -> Dashboard   : http://%s:%d%n", addr.getHostAddress(), dashboardPort);
                        System.out.printf("  -> Mobile URL  : http://%s:%d/mobile%n", addr.getHostAddress(), dashboardPort);
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    public static void main(String[] args) throws Exception {
        List<TestCase> suite = new ArrayList<>();
        if (args.length >= 2) {
            String hash = args[0];
            int len = Integer.parseInt(args[1]);
            long chunk = (args.length >= 3) ? Long.parseLong(args[2]) : 5_000_000L;
            suite.add(new TestCase("Custom Run", hash, "?", len, chunk));
        } else {
            // الـ 5 اختبارات القياسية ورا بعض (نفس Week1Benchmark + Cluster Stress L=6)
            //Target Hash Hex Command: [BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes("999999"))).Replace("-","").ToLower()
            suite.add(new TestCase("Lower bound",    "ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2", "aaaaa",     5, 5_000_000L));
            suite.add(new TestCase("Medium run",     "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f", "z9x2a",     5, 5_000_000L));
            suite.add(new TestCase("Upper bound",    "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145", "99999",     5, 5_000_000L));
            suite.add(new TestCase("Exhaustion",     "0000000000000000000000000000000000000000000000000000000000000000", "NOT_FOUND", 5, 5_000_000L));
            suite.add(new TestCase("Cluster Stress 1", "937377f056160fc4b15e0b770c67136a5f03c15205b4d3bf918268fefa2c6d0a", "999999",    6, 5_000_000L));
            suite.add(new TestCase("Cluster Stress 2", "f43dc8790ed6215684924d362753e3864cb66c0f06084e89ad36b57e15986c6e", "stress",    6, 5_000_000L));
        }

        MasterNodeGUI master = new MasterNodeGUI(
                Protocol.DEFAULT_PORT,
                DashBoardServer.DEFAULT_HTTP_PORT,
                MobileWebSocketServer.DEFAULT_WS_PORT,
                HashUtils.DEFAULT_CHARSET,
                suite
        );
        master.start();
    }
}
