package io.cdp;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongConsumer;

/**
 * Client for the platform's ingestion API (E32-5). JDK 11 or later; no dependencies.
 *
 * <pre>
 * Client c = new Client("https://cdp.example.com", writeKey).workspace("acme");
 * c.track("user-1", "order_completed", Map.of("total", 42));
 * c.identify("user-1", Map.of("email", "a@example.com"));
 * c.flush();
 * </pre>
 *
 * Each event gets an id and a time when it has none, so a retried batch is recognised by the
 * platform and counted once. 429 and 5xx answers and network failures are retried with a
 * growing wait (the server's Retry-After when it sends one); other 4xx answers are not.
 */
public final class Client {
    public static final int MAX_BATCH = 1000;

    /** A request the platform refused, or that kept failing. */
    public static final class CdpException extends RuntimeException {
        private final int status;
        private final String body;

        CdpException(String message, int status, String body) {
            super(message);
            this.status = status;
            this.body = body;
        }

        /** The HTTP status, or 0 when there was no answer. */
        public int status() { return status; }

        public String body() { return body; }
    }

    private final String baseUrl;
    private final String token;
    private String workspace;
    private int batchSize = 500;
    private int maxRetries = 4;
    private Duration timeout = Duration.ofSeconds(30);
    private LongConsumer sleeper = ms -> {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    };
    private final HttpClient http = HttpClient.newHttpClient();
    private List<String> events = new ArrayList<>();
    private List<String> profiles = new ArrayList<>();

    public Client(String baseUrl, String token) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        this.token = token;
    }

    public Client workspace(String name) { this.workspace = name; return this; }

    public Client batchSize(int n) {
        if (n < 1 || n > MAX_BATCH) throw new IllegalArgumentException("batchSize must be 1 to " + MAX_BATCH);
        this.batchSize = n;
        return this;
    }

    public Client maxRetries(int n) { this.maxRetries = n; return this; }

    public Client timeout(Duration d) { this.timeout = d; return this; }

    /** Replaces the wait between retries (milliseconds); for tests. */
    public Client sleeper(LongConsumer s) { this.sleeper = s; return this; }

    /** Never shows the token. */
    @Override
    public String toString() { return "Client(" + baseUrl + ", workspace=" + workspace + ")"; }

    /** Queues one event; a full batch is sent at once. */
    public void track(String profileId, String type, Map<String, ?> properties) {
        track(profileId, type, properties, null, null, null);
    }

    public void track(String profileId, String type, Map<String, ?> properties, String id, Instant ts, String source) {
        StringBuilder b = new StringBuilder("{");
        b.append("\"profile_id\":").append(Json.write(profileId));
        b.append(",\"type\":").append(Json.write(type));
        b.append(",\"properties\":").append(Json.write(properties == null ? Map.of() : properties));
        b.append(",\"id\":").append(Json.write(id != null ? id : UUID.randomUUID().toString()));
        b.append(",\"ts\":").append(Json.write((ts != null ? ts : Instant.now()).toString()));
        if (source != null) b.append(",\"source\":").append(Json.write(source));
        events.add(b.append('}').toString());
        if (events.size() >= batchSize) sendEvents();
    }

    /** Queues a customer's attributes; a full batch is sent at once. */
    public void identify(String profileId, Map<String, ?> attributes) {
        profiles.add("{\"id\":" + Json.write(profileId) + ",\"attributes\":" + Json.write(attributes) + "}");
        if (profiles.size() >= batchSize) sendProfiles();
    }

    /** Sends everything queued. */
    public void flush() {
        sendEvents();
        sendProfiles();
    }

    private void sendEvents() {
        while (!events.isEmpty()) {
            List<String> batch = new ArrayList<>(events.subList(0, Math.min(batchSize, events.size())));
            events = new ArrayList<>(events.subList(batch.size(), events.size()));
            try {
                post("/v1/events", "{\"events\":[" + String.join(",", batch) + "]}");
            } catch (RuntimeException e) {
                batch.addAll(events);
                events = batch;
                throw e;
            }
        }
    }

    private void sendProfiles() {
        while (!profiles.isEmpty()) {
            List<String> batch = new ArrayList<>(profiles.subList(0, Math.min(batchSize, profiles.size())));
            profiles = new ArrayList<>(profiles.subList(batch.size(), profiles.size()));
            try {
                post("/v1/customers/batch", "{\"profiles\":[" + String.join(",", batch) + "]}");
            } catch (RuntimeException e) {
                batch.addAll(profiles);
                profiles = batch;
                throw e;
            }
        }
    }

    private void post(String path, String body) {
        String query = workspace == null ? "" : "?workspace=" + URLEncoder.encode(workspace, StandardCharsets.UTF_8);
        CdpException last = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            long waitMs = Math.min(30_000L, 500L << Math.min(attempt, 10));
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path + query))
                    .timeout(timeout)
                    .header("Authorization", "Bearer " + token)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            try {
                HttpResponse<String> r = http.send(request, HttpResponse.BodyHandlers.ofString());
                int status = r.statusCode();
                if (status < 300) return;
                last = new CdpException(path + ": HTTP " + status, status, r.body());
                if (status != 429 && status < 500) throw last;
                String retryAfter = r.headers().firstValue("Retry-After").orElse("");
                if (retryAfter.matches("\\d+")) waitMs = Math.min(60_000L, Long.parseLong(retryAfter) * 1000L);
            } catch (IOException e) {
                last = new CdpException(path + ": " + e.getMessage(), 0, null);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CdpException(path + ": interrupted", 0, null);
            }
            if (attempt < maxRetries) sleeper.accept(waitMs);
        }
        throw last;
    }
}
