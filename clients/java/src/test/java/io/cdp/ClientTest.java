package io.cdp;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Runs without a test framework: {@code java -cp out io.cdp.ClientTest}. Exits 1 on a failure. */
public final class ClientTest {
    record Seen(String path, String auth, String body) {}

    static final class Fake {
        final List<Seen> seen = new ArrayList<>();
        final List<int[]> script = new ArrayList<>(); // {status, retryAfter or 0}
        final HttpServer server;

        Fake() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", ex -> {
                String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                seen.add(new Seen(ex.getRequestURI().toString(), ex.getRequestHeaders().getFirst("Authorization"), body));
                int[] step = script.isEmpty() ? new int[] {200, 0} : script.remove(0);
                if (step[1] > 0) ex.getResponseHeaders().add("Retry-After", String.valueOf(step[1]));
                byte[] out = (step[0] < 300 ? "{\"ok\":true}" : "{\"error\":\"no\"}").getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(step[0], out.length);
                ex.getResponseBody().write(out);
                ex.close();
            });
            server.start();
        }

        String url() { return "http://127.0.0.1:" + server.getAddress().getPort(); }

        void close() { server.stop(0); }
    }

    static int failures = 0;

    static void check(boolean ok, String what) {
        if (!ok) {
            failures++;
            System.err.println("FAIL: " + what);
        } else {
            System.out.println("ok: " + what);
        }
    }

    public static void main(String[] args) throws Exception {
        batching();
        retries();
        refusal();
        json();
        if (failures > 0) System.exit(1);
    }

    static void batching() throws Exception {
        Fake f = new Fake();
        Client c = new Client(f.url(), "k1").workspace("acme").batchSize(2);
        for (int i = 0; i < 5; i++) c.track("p" + i, "visit", Map.of("n", i));
        check(f.seen.size() == 2, "two full batches went out at once");
        c.flush();
        check(f.seen.size() == 3, "the rest went on flush");
        Seen first = f.seen.get(0);
        check(first.path().equals("/v1/events?workspace=acme"), "path and workspace");
        check("Bearer k1".equals(first.auth()), "the key is sent");
        check(first.body().contains("\"id\":\"") && first.body().contains("\"ts\":\""), "an id and a time are added");
        c.identify("u1", Map.of("email", "a@example.com"));
        c.flush();
        check(f.seen.get(3).path().startsWith("/v1/customers/batch"), "customers go to the batch route");
        check(!c.toString().contains("k1"), "the token is not shown");
        f.close();
    }

    static void retries() throws Exception {
        Fake f = new Fake();
        f.script.add(new int[] {503, 0});
        f.script.add(new int[] {429, 2});
        List<Long> waits = new ArrayList<>();
        Client c = new Client(f.url(), "k").sleeper(waits::add);
        c.track("p", "visit", Map.of(), "e1", java.time.Instant.parse("2026-01-01T00:00:00Z"), null);
        c.flush();
        check(f.seen.size() == 3, "retried twice then sent");
        check(f.seen.get(0).body().equals(f.seen.get(2).body()), "the retry resends the same ids");
        check(waits.equals(List.of(500L, 2000L)), "growing wait, then Retry-After");
        f.close();
    }

    static void refusal() throws Exception {
        Fake f = new Fake();
        f.script.add(new int[] {422, 0});
        Client c = new Client(f.url(), "k").sleeper(ms -> {});
        c.track("p", "visit", null);
        try {
            c.flush();
            check(false, "a refusal throws");
        } catch (Client.CdpException e) {
            check(e.status() == 422 && f.seen.size() == 1, "a refusal is not retried");
        }
        c.flush();
        check(f.seen.size() == 2, "the event is kept and goes again");
        f.close();
    }

    static void json() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("a", "q\"\n");
        m.put("b", List.of(1, true, 2.5));
        m.put("c", null);
        check(Json.write(m).equals("{\"a\":\"q\\\"\\n\",\"b\":[1,true,2.5],\"c\":null}"), "json escaping and nesting");
        try {
            Json.write(Double.NaN);
            check(false, "NaN is refused");
        } catch (IllegalArgumentException e) {
            check(true, "NaN is refused");
        }
    }
}
