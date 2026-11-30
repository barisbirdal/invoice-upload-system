package com.hugin.invoice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.client.WebClientOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static com.hugin.invoice.EventBusAddresses.USER_LOG;

// Yüksek yük (5K-10K+ istek) için Bulk API (/_bulk) ve Batch Buffer destekli UserLogVerticle
public class UserLogVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(UserLogVerticle.class);

    private WebClient webClient;
    private String esHost;
    private int esPort;
    private String esIndex;
    private int bulkSize;
    private final List<JsonObject> logBuffer = new ArrayList<>();

    @Override
    public void start(Promise<Void> startPromise) {
        JsonObject esConfig = config().getJsonObject("elasticsearch", new JsonObject());
        this.esHost = esConfig.getString("host", "localhost");
        this.esPort = esConfig.getInteger("port", 9200);
        this.esIndex = esConfig.getString("index", "user-logs");
        this.bulkSize = esConfig.getInteger("bulkSize", 500);
        long flushIntervalMs = esConfig.getLong("flushIntervalMs", 500L);

        WebClientOptions clientOptions = new WebClientOptions()
                .setMaxPoolSize(20)
                .setKeepAlive(true)
                .setConnectTimeout(5000);
        this.webClient = WebClient.create(vertx, clientOptions);

        // EventBus'taki "user.log" kanalını dinliyoruz
        vertx.eventBus().<JsonObject>consumer(USER_LOG, msg -> handleUserLog(msg.body()));

        // Belirli aralıklarla (varsayılan 500ms) buffer'da bekleyen logları Elasticsearch'e topluca (Bulk) gönder
        vertx.setPeriodic(flushIntervalMs, id -> flushBulk());

        logger.info("UserLogVerticle hazır! Bulk hedefi: http://{}:{}/{} (bulkSize={}, flush={}ms)",
                esHost, esPort, esIndex, bulkSize, flushIntervalMs);
        startPromise.complete();
    }

    private void handleUserLog(JsonObject logEvent) {
        String level = logEvent.getString("level", "INFO");
        String summary = String.format("USER_LOG | user=%s | %s %s | status=%d | duration=%dms | msg=%s",
                logEvent.getString("user"),
                logEvent.getString("method"),
                logEvent.getString("path"),
                logEvent.getInteger("statusCode"),
                logEvent.getLong("durationMs"),
                logEvent.getString("message"));

        // 1. SLF4J + Async Logback ile konsola ve dosyaya bas
        if ("ERROR".equals(level)) {
            logger.error(summary);
        } else if ("WARN".equals(level)) {
            logger.warn(summary);
        } else {
            logger.info(summary);
        }

        // 2. Logu buffer'a ekle; bulkSize dolduğunda hemen toplu gönder
        logBuffer.add(logEvent);
        if (logBuffer.size() >= bulkSize) {
            flushBulk();
        }
    }

    // Buffer'daki logları tek bir Elasticsearch _bulk (NDJSON) isteğiyle gönderir
    private void flushBulk() {
        if (logBuffer.isEmpty()) {
            return;
        }

        List<JsonObject> batch = new ArrayList<>(logBuffer);
        logBuffer.clear();

        StringBuilder ndjson = new StringBuilder(batch.size() * 256);
        String actionLine = "{\"index\":{\"_index\":\"" + esIndex + "\"}}\n";
        for (JsonObject doc : batch) {
            ndjson.append(actionLine);
            ndjson.append(doc.encode()).append('\n');
        }

        Buffer payload = Buffer.buffer(ndjson.toString(), StandardCharsets.UTF_8.name());

        webClient.post(esPort, esHost, "/_bulk")
                .putHeader("Content-Type", "application/x-ndjson")
                .sendBuffer(payload)
                .onSuccess(resp -> {
                    if (resp.statusCode() >= 300) {
                        logger.error("Elasticsearch Bulk hatası (HTTP {}): {}", resp.statusCode(), resp.bodyAsString());
                    }
                })
                .onFailure(err -> logger.error("Elasticsearch Bulk gönderilemedi ({} log): {}", batch.size(), err.getMessage()));
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        flushBulk();
        stopPromise.complete();
    }
}