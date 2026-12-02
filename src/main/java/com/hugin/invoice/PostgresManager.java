package com.hugin.invoice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;

import static com.hugin.invoice.EventBusAddresses.*;

/**
 * PostgreSQL veritabanı erişim köprüsü (EventBus Client).
 * InvoiceRepository arayüzünü implemente eder; InvoiceManager'dan gelen
 * tekil CRUD komutlarını Vert.x EventBus üzerinden PostgresVerticle'a iletir.
 *
 * Katman sırası: InvoiceManager -> PostgresManager -> EventBus -> PostgresVerticle
 */
public class PostgresManager implements InvoiceRepository {

    private final Vertx vertx;

    // Constructor Injection: EventBus erişimi için Vertx örneği dışarıdan verilir
    public PostgresManager(Vertx vertx) {
        this.vertx = vertx;
    }

    // EventBus "db.get" adresine okuma sorgusunu gönderir ve dönen Message zarfından body'yi çıkarır
    @Override
    public Future<Object> get(JsonObject query) {
        return vertx.eventBus().request(DB_GET, query).map(Message::body);
    }

    // EventBus "db.insert" adresine yeni kayıt verisini gönderir
    @Override
    public Future<JsonObject> insert(JsonObject data) {
        return vertx.eventBus().<JsonObject>request(DB_INSERT, data).map(Message::body);
    }

    // EventBus "db.update" adresine güncellenecek veriyi gönderir
    @Override
    public Future<JsonObject> update(JsonObject data) {
        return vertx.eventBus().<JsonObject>request(DB_UPDATE, data).map(Message::body);
    }

    // EventBus "db.delete" adresine silinecek kaydın entity ve ID bilgisini gönderir
    @Override
    public Future<JsonObject> delete(JsonObject query) {
        return vertx.eventBus().<JsonObject>request(DB_DELETE, query).map(Message::body);
    }
}
