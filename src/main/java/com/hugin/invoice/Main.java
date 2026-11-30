package com.hugin.invoice;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();

        vertx.fileSystem().readFile("config.json")
                .compose(buffer -> {
                    JsonObject config = buffer.toJsonObject();
                    DeploymentOptions options = new DeploymentOptions().setConfig(config);

                    return vertx.deployVerticle(new UserLogVerticle(), options)
                            .compose(id -> vertx.deployVerticle(new PostgresVerticle(), options))
                            .compose(id -> vertx.deployVerticle(new HttpServerVerticle(), options));
                })
                .onSuccess(id -> logger.info("Tüm sistem config.json ayarlarıyla başarıyla başlatıldı!"))
                .onFailure(err -> logger.error("Sistem başlatılamadı: {}", err.getMessage(), err));
    }
}