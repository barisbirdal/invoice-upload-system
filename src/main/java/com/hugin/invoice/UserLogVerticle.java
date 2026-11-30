package com.hugin.invoice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.hugin.invoice.EventBusAddresses.USER_LOG;

// EventBus'tan gelen tüm user loglarını hem SLF4J (konsol/dosya) hem de Elasticsearch/Kibana'ya basar
public class UserLogVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(UserLogVerticle.class);

    private WebClient webClient;
    private String esHost;
    private int esPort;
    private String esIndex;

    @Override
    public void start(Promise<Void> startPromise) {
        JsonObject esConfig = config().getJsonObject("elasticsearch", new JsonObject());
        this.esHost = esConfig.getString("host", "localhost");
        this.esPort = esConfig.getInteger("port", 9200);
        this.esIndex = esConfig.getString("index", "user-logs");
        this.webClient = WebClient.create(vertx);

        // EventBus'taki "user.log" kanalını dinliyoruz
        vertx.eventBus().<JsonObject>consumer(USER_LOG, msg -> handleUserLog(msg.body()));

        logger.info("UserLogVerticle hazır! Elasticsearch hedefi: http://{}:{}/{}", esHost, esPort, esIndex);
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

        // 1. SLF4J + Logback ile konsola ve logs/application.log dosyasına log bas
        if ("ERROR".equals(level)) {
            logger.error(summary);
        } else if ("WARN".equals(level)) {
            logger.warn(summary);
        } else {
            logger.info(summary);
        }

        // 2. Asenkron olarak Elasticsearch'e (Kibana'da görünmesi için) gönder
        webClient.post(esPort, esHost, "/" + esIndex + "/_doc")
                .putHeader("Content-Type", "application/json")
                .sendJsonObject(logEvent)
                .onFailure(err -> logger.error("Elasticsearch'e log gönderilemedi: {}", err.getMessage()));
    }
}