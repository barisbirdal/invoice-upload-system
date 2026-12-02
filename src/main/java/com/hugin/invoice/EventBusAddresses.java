package com.hugin.invoice;

/**
 * Sistemdeki tüm Vert.x EventBus kanal adreslerini tek merkezde tutan sabitler sınıfı.
 * Her dinleyici Verticle'ın tek ve net bir EventBus adresi vardır (1 Verticle = 1 Kanal).
 * 'final' olarak tanımlanmıştır ve 'private' constructor ile nesne üretimi engellenmiştir.
 */
public final class EventBusAddresses {

    private EventBusAddresses() {}

    // İş mantığı katmanı (HttpServerVerticle -> InvoiceVerticle)
    public static final String INVOICE_SERVICE = "invoice.service";

    // Veritabanı katmanı (PostgresManager -> PostgresVerticle)
    public static final String POSTGRES_SERVICE = "postgres.service";

    // Asenkron loglama katmanı (HttpServerVerticle -> UserLogVerticle)
    public static final String USER_LOG = "user.log";
}
