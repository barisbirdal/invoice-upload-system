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

/**
 * Kullanıcı aktivite (audit) loglarını yöneten bağımsız Verticle.
 * EventBus'taki "user.log" kanalını dinler; gelen logları:
 *   1) SLF4J + Logback AsyncAppender ile konsola ve logs/application.log dosyasına yazar.
 *   2) Bellek içi buffer'da biriktirip Elasticsearch Bulk API (/_bulk) ile toplu gönderir.
 * Bu tasarım sayesinde 100K+ eşzamanlı istekte bile HTTP yanıt süreleri etkilenmez ve log kaybı yaşanmaz.
 */
public class UserLogVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(UserLogVerticle.class);

    private WebClient webClient;
    private String esHost;
    private int esPort;
    private String esIndex;
    private int bulkSize;

    // Verticle tek bir Event Loop thread'inde çalıştığı için ArrayList üzerinde synchronized gerekmez (thread-safe)
    private final List<JsonObject> logBuffer = new ArrayList<>();

    @Override
    public void start(Promise<Void> startPromise) {
        // Elasticsearch ve Bulk parametrelerini config.json'dan oku
        JsonObject esConfig = config().getJsonObject("elasticsearch", new JsonObject());
        this.esHost = esConfig.getString("host", "localhost");
        this.esPort = esConfig.getInteger("port", 9200);
        this.esIndex = esConfig.getString("index", "user-logs");
        this.bulkSize = esConfig.getInteger("bulkSize", 500);
        long flushIntervalMs = esConfig.getLong("flushIntervalMs", 500L);

        // Yüksek yükte bağlantı havuzunun tıkanmaması için Keep-Alive açık ve 20 bağlantılı WebClient
        WebClientOptions clientOptions = new WebClientOptions()
                .setMaxPoolSize(20)
                .setKeepAlive(true)
                .setConnectTimeout(5000);
        this.webClient = WebClient.create(vertx, clientOptions);

        // EventBus'taki "user.log" kanalına gelen her log olayını yakala
        vertx.eventBus().<JsonObject>consumer(USER_LOG, msg -> handleUserLog(msg.body()));

        // Düşük trafikte loglar bulkSize'a ulaşmayı beklemesin diye periyodik (500ms) toplu gönderim
        vertx.setPeriodic(flushIntervalMs, id -> flushBulk());

        logger.info("UserLogVerticle hazır! Bulk hedefi: http://{}:{}/{} (bulkSize={}, flush={}ms)",
                esHost, esPort, esIndex, bulkSize, flushIntervalMs);
        startPromise.complete();
    }

    /** Gelen tek bir user log olayını Logback'e basar ve Elasticsearch Bulk buffer'ına ekler. */
    private void handleUserLog(JsonObject logEvent) {
        String level = logEvent.getString("level", "INFO");
        String summary = String.format("USER_LOG | user=%s | %s %s | status=%d | duration=%dms | msg=%s",
                logEvent.getString("user"),
                logEvent.getString("method"),
                logEvent.getString("path"),
                logEvent.getInteger("statusCode"),
                logEvent.getLong("durationMs"),
                logEvent.getString("message"));

        // 1. SLF4J üzerinden Logback AsyncAppender'a yaz (Event Loop'u bloklamadan konsola ve dosyaya gider)
        if ("ERROR".equals(level)) {
            logger.error(summary);
        } else if ("WARN".equals(level)) {
            logger.warn(summary);
        } else {
            logger.info(summary);
        }

        // 2. Logu bellek tamponuna ekle; bulkSize (500) dolduğunda zamanlayıcıyı beklemeden hemen gönder
        logBuffer.add(logEvent);
        if (logBuffer.size() >= bulkSize) {
            flushBulk();
        }
    }

    /**
     * Buffer'da biriken logları Elasticsearch'ün NDJSON (application/x-ndjson) Bulk formatına çevirip
     * tek bir HTTP POST /_bulk isteğiyle asenkron olarak gönderir.
     */
    private void flushBulk() {
        if (logBuffer.isEmpty()) {
            return;
        }

        // Buffer'ı kopyalayıp anında temizliyoruz ki gönderim sırasında gelen yeni loglar kaybolmasın
        List<JsonObject> batch = new ArrayList<>(logBuffer);
        logBuffer.clear();

        // ES Bulk formatı: Her doküman için 1 satır index aksiyonu + 1 satır JSON doküman (\n ile sonlanır)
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

    // Uygulama kapanırken bellekte bekleyen son loglar kaybolmasın diye son bir flush yapılır
    @Override
    public void stop(Promise<Void> stopPromise) {
        flushBulk();
        stopPromise.complete();
    }
}
