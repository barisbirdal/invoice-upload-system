package com.hugin.invoice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.hugin.invoice.EventBusAddresses.POSTGRES_SERVICE;

/**
 * PostgreSQL veritabanı Verticle'ı.
 * Yalnızca kendi Verticle görevlerini yürütür:
 * 1. config.json ayarlarıyla non-blocking PgPool bağlantı havuzunu kurar.
 * 2. Açılışta harici migration/init.sql dosyasını çalıştırarak tabloları hazırlar.
 * 3. Tek bir EventBus kanalını (postgres.service) dinler ve gelen 'operation'
 *    bilgisine göre gerçek SQL işlemleri için PostgresRepository'ye devreder.
 */
public class PostgresVerticle extends AbstractVerticle {

    private static final Logger logger = LoggerFactory.getLogger(PostgresVerticle.class);

    // Non-blocking PostgreSQL bağlantı havuzu
    private Pool client;
    // Gerçek SQL ve Transaction işlemlerini yürüten Repository katmanı
    private InvoiceRepository repository;

    @Override
    public void start(Promise<Void> startPromise) {
        // Bağlantı bilgilerini config.json dosyasından oku
        JsonObject dbConfig = config().getJsonObject("db", new JsonObject());

        PgConnectOptions connectOptions = new PgConnectOptions()
                .setHost(dbConfig.getString("host", "localhost"))
                .setPort(dbConfig.getInteger("port", 5433))
                .setDatabase(dbConfig.getString("database", "upload_system"))
                .setUser(dbConfig.getString("user", "postgres"))
                .setPassword(dbConfig.getString("password", "1234"));

        // Bağlantı havuzu boyutu (yüksek eşzamanlı yük için config.json'da 20 olarak ayarlandı)
        PoolOptions poolOptions = new PoolOptions().setMaxSize(dbConfig.getInteger("poolSize", 5));
        client = PgBuilder.pool()
                .with(poolOptions)
                .connectingTo(connectOptions)
                .using(vertx)
                .build();

        // Repository implementasyonunu oluştur (Verticle doğrudan SQL çalıştırmaz)
        repository = new PostgresRepository(client);

        String migrationPath = dbConfig.getString("migrationPath", "migration/init.sql");

        // Tabloları Java kodu içinde değil, resources/migration/init.sql dosyasını çalıştırarak hazırla
        vertx.fileSystem().readFile(migrationPath)
                .compose(buffer -> client.query(buffer.toString()).execute())
                .onSuccess(v -> {
                    logger.info("PostgresVerticle: Migration ({}) başarıyla çalıştırıldı!", migrationPath);
                    vertx.eventBus().<JsonObject>consumer(POSTGRES_SERVICE, this::handleRequest);
                    startPromise.complete();
                })
                .onFailure(err -> {
                    logger.error("PostgresVerticle Migration hatası: {}", err.getMessage(), err);
                    startPromise.fail(err);
                });
    }

    /** Tekil "postgres.service" kanalından gelen CRUD isteğini PostgresRepository'ye yönlendirir. */
    private void handleRequest(Message<JsonObject> msg) {
        JsonObject body = msg.body();
        String operation = body.getString("operation", "");

        Future<?> resultFuture = switch (operation) {
            case "get" -> repository.get(body);
            case "insert" -> repository.insert(body);
            case "update" -> repository.update(body);
            case "delete" -> repository.delete(body);
            default -> Future.failedFuture("Desteklenmeyen DB operasyonu: " + operation);
        };

        int failCode = switch (operation) {
            case "insert" -> 500;
            case "get", "update", "delete" -> 404;
            default -> 400;
        };

        resultFuture
                .onSuccess(msg::reply)
                .onFailure(err -> msg.fail(failCode, err.getMessage()));
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        if (client != null) {
            client.close().onComplete(ar -> stopPromise.complete());
        } else {
            stopPromise.complete();
        }
    }
}
