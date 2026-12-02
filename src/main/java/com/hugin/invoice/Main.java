package com.hugin.invoice;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Uygulamanın giriş noktası (Bootstrap).
 * Yapılandırmayı harici config.json dosyasından asenkron okur ve
 * Verticle'ları bağımlılık sırasına göre (Log -> DB -> İş Mantığı -> HTTP) ayağa kaldırır.
 */
public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        // Vert.x çekirdek motorunu (Event Loop'lar ve EventBus) başlat
        Vertx vertx = Vertx.vertx();

        // resources/config.json dosyasını non-blocking şekilde oku ve tüm Verticle'lara enjekte et
        vertx.fileSystem().readFile("config.json")
                .compose(buffer -> {
                    JsonObject config = buffer.toJsonObject();
                    DeploymentOptions options = new DeploymentOptions().setConfig(config);

                    // Sıralı deploy (.compose zinciri):
                    // 1. UserLogVerticle: Log/Elasticsearch kanalı önce hazır olsun
                    // 2. PostgresVerticle: DB bağlantısı, migration/init.sql ve db.* consumer'ları tamamlansın
                    // 3. InvoiceVerticle: İş mantığı (invoice.service) kanalı dinlemeye hazır olsun
                    // 4. HttpServerVerticle: Alt katmanlar hazır olunca HTTP 8080 trafiğe açılsın
                    return vertx.deployVerticle(new UserLogVerticle(), options)
                            .compose(id -> vertx.deployVerticle(new PostgresVerticle(), options))
                            .compose(id -> vertx.deployVerticle(new InvoiceVerticle(), options))
                            .compose(id -> vertx.deployVerticle(new HttpServerVerticle(), options));
                })
                .onSuccess(id -> logger.info("Tüm sistem config.json ayarlarıyla başarıyla başlatıldı!"))
                .onFailure(err -> logger.error("Sistem başlatılamadı: {}", err.getMessage(), err));
    }
}
