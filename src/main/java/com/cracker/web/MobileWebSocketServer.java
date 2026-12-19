package com.cracker.web;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

public class MobileWebSocketServer {

    public static final int DEFAULT_WS_PORT = 8091;
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private final int port;
    private final Consumer<WebSocketConnection> onClientConnected;
    private ServerSocket serverSocket;
    private ExecutorService pool;

    public MobileWebSocketServer(int port, Consumer<WebSocketConnection> onClientConnected) {
        this.port = port;
        this.onClientConnected = onClientConnected;
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket(port);
        pool = Executors.newCachedThreadPool();

        Thread acceptThread = new Thread(() -> {
            while (!serverSocket.isClosed()) {
                try {
                    Socket socket = serverSocket.accept();
                    pool.submit(() -> handleHandshake(socket));
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) {
                        System.err.println("[WebSocket] Accept error: " + e.getMessage());
                    }
                }
            }
        }, "ws-accept-thread");
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    public void stop() {
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    private void handleHandshake(Socket socket) {
        try {
            InputStream rawIn = new BufferedInputStream(socket.getInputStream());
            OutputStream rawOut = socket.getOutputStream();

            // قراءة HTTP Upgrade headers بايت ببايت لحد \r\n\r\n عشان منضيعش أي بايت من فريمات WebSocket
            String headers = readHttpHeaders(rawIn);
            if (headers == null) {
                socket.close();
                return;
            }

            String wsKey = null;
            for (String line : headers.split("\r\n")) {
                int idx = line.indexOf(':');
                if (idx > 0 && line.substring(0, idx).trim().equalsIgnoreCase("Sec-WebSocket-Key")) {
                    wsKey = line.substring(idx + 1).trim();
                    break;
                }
            }

            if (wsKey == null) {
                socket.close();
                return;
            }

            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] hash = sha1.digest((wsKey + WS_GUID).getBytes(StandardCharsets.UTF_8));
            String acceptKey = Base64.getEncoder().encodeToString(hash);

            String response = "HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + acceptKey + "\r\n\r\n";

            rawOut.write(response.getBytes(StandardCharsets.UTF_8));
            rawOut.flush();

            WebSocketConnection conn = new WebSocketConnection(socket, rawIn, rawOut);
            onClientConnected.accept(conn);

        } catch (Exception e) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    private static String readHttpHeaders(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(512);
        int state = 0; // البحث عن \r\n\r\n
        while (true) {
            int b = in.read();
            if (b == -1) return null;
            buf.write(b);
            if (buf.size() > 16_384) return null;

            if (state == 0 && b == '\r') state = 1;
            else if (state == 1 && b == '\n') state = 2;
            else if (state == 2 && b == '\r') state = 3;
            else if (state == 3 && b == '\n') return buf.toString(StandardCharsets.UTF_8);
            else state = (b == '\r') ? 1 : 0;
        }
    }

    public static class WebSocketConnection {
        private final Socket socket;
        private final InputStream in;
        private final OutputStream out;

        WebSocketConnection(Socket socket, InputStream in, OutputStream out) {
            this.socket = socket;
            this.in = in;
            this.out = out;
        }

        public Socket getSocket() {
            return socket;
        }

        public String getRemoteIp() {
            return socket.getInetAddress().getHostAddress();
        }

        public String readText() throws IOException {
            while (true) {
                int b0 = in.read();
                if (b0 == -1) return null;
                int b1 = in.read();
                if (b1 == -1) return null;

                int opcode = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                long len = b1 & 0x7F;

                if (len == 126) {
                    int h = in.read();
                    int l = in.read();
                    if (h == -1 || l == -1) return null;
                    len = ((h & 0xFF) << 8) | (l & 0xFF);
                } else if (len == 127) {
                    len = 0;
                    for (int i = 0; i < 8; i++) {
                        int x = in.read();
                        if (x == -1) return null;
                        len = (len << 8) | (x & 0xFF);
                    }
                }

                byte[] mask = new byte[4];
                if (masked && !readExact(in, mask, 4)) {
                    return null;
                }

                if (len > 1_048_576) {
                    throw new IOException("WebSocket frame too large: " + len);
                }

                byte[] payload = new byte[(int) len];
                if (len > 0 && !readExact(in, payload, (int) len)) {
                    return null;
                }

                if (masked) {
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] ^= mask[i & 3];
                    }
                }

                if (opcode == 0x8) { // Close frame
                    return null;
                } else if (opcode == 0x9) { // Ping -> Pong
                    sendFrame(0xA, payload);
                } else if (opcode == 0x1) { // Text frame
                    return new String(payload, StandardCharsets.UTF_8);
                }
            }
        }

        public synchronized void sendText(String text) {
            try {
                byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
                sendFrame(0x1, bytes);
            } catch (IOException ignored) {
            }
        }

        private synchronized void sendFrame(int opcode, byte[] payload) throws IOException {
            out.write(0x80 | (opcode & 0x0F));
            int len = payload.length;
            if (len < 126) {
                out.write(len);
            } else if (len < 65_536) {
                out.write(126);
                out.write((len >> 8) & 0xFF);
                out.write(len & 0xFF);
            } else {
                out.write(127);
                for (int i = 7; i >= 0; i--) {
                    out.write((int) ((len >>> (8 * i)) & 0xFF));
                }
            }
            out.write(payload);
            out.flush();
        }

        public void closeQuietly() {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }

        private static boolean readExact(InputStream in, byte[] buf, int len) throws IOException {
            int offset = 0;
            while (offset < len) {
                int r = in.read(buf, offset, len - offset);
                if (r == -1) return false;
                offset += r;
            }
            return true;
        }
    }
}
