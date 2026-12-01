package org.tinyest.arcrun.client;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.tinyest.arcrun.client.model.DeliveryStatus;
import org.tinyest.arcrun.client.model.PageRequest;
import org.tinyest.arcrun.client.model.WebhookDelivery;
import tools.jackson.core.type.TypeReference;

/** Webhook delivery inspection ({@code GET /webhook-deliveries}). */
public final class DeliveriesApi {

    private static final TypeReference<List<WebhookDelivery>> DELIVERY_LIST = new TypeReference<>() { };

    private final Transport transport;

    DeliveriesApi(Transport transport) {
        this.transport = transport;
    }

    /** One page of deliveries, most recently updated first. {@code status} may be null for all. */
    public List<WebhookDelivery> list(DeliveryStatus status, PageRequest page) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("page", Integer.toString(page.page()));
        params.put("page_size", Integer.toString(page.size()));
        params.put("status", status == null ? null : status.queryValue());
        return transport.read(transport.exchange("GET", "/webhook-deliveries", params, null, 200), DELIVERY_LIST);
    }
}
