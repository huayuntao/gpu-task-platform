package com.jobprep.gputask.predict;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/** 假的推理服务，协议和 predict/serve.py 一样：框是 [x, y, x+1, y+1]，点在 x = 0 就是没有目标。记下收到的每个请求。 */
public class FakeModel implements AutoCloseable {

    private final HttpServer server;

    private final ObjectMapper om = new ObjectMapper();

    public final List<String> encoded = new CopyOnWriteArrayList<>();

    /** 每次画框，一起画了几个。 */
    public final List<Integer> batches = new CopyOnWriteArrayList<>();

    /** 按先后顺序：encode 或者 decode。 */
    public final List<String> calls = new CopyOnWriteArrayList<>();

    final Set<String> features = ConcurrentHashMap.newKeySet();

    volatile long encodeMs;

    volatile long decodeMs;

    volatile boolean broken;

    public FakeModel() {
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        }
        catch (IOException e) {
            throw new IllegalStateException(e);
        }
        server.createContext("/", this::handle);
        server.setExecutor(Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "fake-model");
            t.setDaemon(true);
            return t;
        }));
        server.start();
    }

    public String url() {
        return "http://127.0.0.1:" + port();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange e) throws IOException {
        String path = e.getRequestURI().getPath();
        if (path.equals("/health")) {
            e.sendResponseHeaders(200, -1);
            e.close();
            return;
        }
        JsonNode body = om.readTree(e.getRequestBody());
        calls.add(path.substring(1));
        JsonNode answer = om.createObjectNode();
        if (path.equals("/encode")) {
            pause(encodeMs);
            encoded.add(body.get("images").get(0).asText());
            features.add(body.get("images").get(0).asText());
        }
        else {
            pause(decodeMs);
            batches.add(body.get("items").size());
            ArrayNode boxes = om.createArrayNode();
            for (JsonNode item : body.get("items")) {
                int x = item.get(1).asInt();
                int y = item.get(2).asInt();
                if (!features.contains(item.get(0).asText())) {
                    boxes.add("miss");
                }
                else if (x == 0) {
                    boxes.addNull();
                }
                else {
                    boxes.addArray().add(x).add(y).add(x + 1).add(y + 1);
                }
            }
            answer = om.createObjectNode().set("boxes", boxes);
        }
        byte[] out = om.writeValueAsBytes(answer);
        e.sendResponseHeaders(broken ? 500 : 200, out.length);
        e.getResponseBody().write(out);
        e.close();
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
