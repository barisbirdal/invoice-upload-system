package com.hugin.invoice;

/**
 * Sistemdeki tüm Vert.x EventBus kanal adreslerini tek merkezde tutan sabitler sınıfı.
 * 'final' olarak tanımlanmıştır (kalıtım alınamaz) ve 'private' constructor ile nesne üretimi engellenmiştir.
 * Amaç: Kod içinde tırnak arası string (magic string) yazım hatalarını önlemek.
 */
public final class EventBusAddresses {

    private EventBusAddresses() {}

    // Veritabanı katmanı (InvoiceManager -> PostgresVerticle) için 4 tekil CRUD komutu
    public static final String DB_GET = "db.get";
    public static final String DB_INSERT = "db.insert";
    public static final String DB_UPDATE = "db.update";
    public static final String DB_DELETE = "db.delete";

    // Kullanıcı hareketlerini (HttpServerVerticle -> UserLogVerticle) taşıyan asenkron log kanalı
    public static final String USER_LOG = "user.log";
}
