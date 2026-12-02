package com.hugin.invoice;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;

/**
 * Veritabanı erişim sözleşmesi (Repository Pattern - Interface).
 * İş katmanı (InvoiceService) veritabanı teknolojisini (PostgreSQL/MSSQL) bilmez;
 * yalnızca bu arayüzdeki 4 temel asenkron CRUD metodunu çağırır (Dependency Inversion).
 */
public interface InvoiceRepository {

    /**
     * Veri okuma işlemi.
     * Liste (JsonArray) veya tekil detay (JsonObject) dönebildiği için dönüş tipi Future<Object>'tir.
     */
    Future<Object> get(JsonObject query);

    /** Yeni kayıt ekler ve oluşturulan kaydı (ID dahil) asenkron döner. */
    Future<JsonObject> insert(JsonObject data);

    /** Mevcut kaydı günceller ve güncel kaydı asenkron döner. */
    Future<JsonObject> update(JsonObject data);

    /** Belirtilen kaydı siler ve silme sonucunu asenkron döner. */
    Future<JsonObject> delete(JsonObject query);
}
