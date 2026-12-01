package org.tinyest.arcrun.client;

import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.tinyest.arcrun.client.model.BatchQuery;
import org.tinyest.arcrun.client.model.BatchStats;
import org.tinyest.arcrun.client.model.BatchSummary;
import org.tinyest.arcrun.client.model.Dag;
import org.tinyest.arcrun.client.model.PageRequest;
import org.tinyest.arcrun.client.model.Rule;
import org.tinyest.arcrun.client.model.StopBatchResult;
import org.tinyest.arcrun.client.model.UpdateBatchRulesResult;
import tools.jackson.core.type.TypeReference;

/** Batch endpoints. Obtain it with {@link ArcRunClient#batches()}. */
public final class BatchesApi {

    private static final TypeReference<List<BatchSummary>> BATCH_LIST = new TypeReference<>() { };

    /** Declared type keeps the polymorphic {@code type} field on each rule. */
    private record UpdateRulesBody(String kind, List<Rule> rules) {
    }

    private final Transport transport;

    BatchesApi(Transport transport) {
        this.transport = transport;
    }

    /** Aggregate progress of a batch. Empty when it has no current task (archived or all deduplicated). */
    public Optional<BatchStats> get(UUID batchId) {
        HttpResponse<byte[]> response = transport.exchange("GET", "/batch/" + batchId, null, null, 200, 404);
        return response.statusCode() == 404 ? Optional.empty() : Optional.of(transport.read(response, BatchStats.class));
    }

    /** One page of batches, newest first. */
    public List<BatchSummary> list(BatchQuery query, PageRequest page) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("page", Integer.toString(page.page()));
        params.put("page_size", Integer.toString(page.size()));
        params.put("name", query.name());
        params.put("kind", query.kind());
        params.put("status", query.status() == null ? null : query.status().wireName());
        params.put("created_after", query.createdAfter() == null ? null : query.createdAfter().toString());
        params.put("created_before", query.createdBefore() == null ? null : query.createdBefore().toString());
        params.put("scope", query.scope());
        params.put("metadata", query.metadata() == null ? null : transport.json().writeValueAsString(query.metadata()));
        params.put("search", query.search());
        return transport.read(transport.exchange("GET", "/batches", params, null, 200), BATCH_LIST);
    }

    /** Every batch matching {@code query}, fetched page by page as the stream is consumed. */
    public Stream<BatchSummary> stream(BatchQuery query) {
        return Pages.stream(PageRequest.DEFAULT_SIZE, page -> list(query, page));
    }

    /**
     * Cancels every non-terminal task of the batch.
     *
     * @throws ArcRunNotFoundException when the batch has no current task
     */
    public StopBatchResult stop(UUID batchId) {
        return transport.read(transport.exchange("DELETE", "/batch/" + batchId, null, null, 200), StopBatchResult.class);
    }

    /**
     * Replaces the rules of the batch's Waiting, Pending and Paused tasks of {@code kind}. An
     * empty list removes their rules; active tasks keep theirs.
     */
    public UpdateBatchRulesResult updateRules(UUID batchId, String kind, List<Rule> rules) {
        HttpResponse<byte[]> response = transport.exchange("PATCH", "/batch/" + batchId + "/rules", null,
                new UpdateRulesBody(kind, List.copyOf(rules)), 200);
        return transport.read(response, UpdateBatchRulesResult.class);
    }

    /** Tasks and dependency links of a batch (archived tasks excluded). */
    public Dag dag(UUID batchId) {
        return transport.read(transport.exchange("GET", "/dag/" + batchId, null, null, 200), Dag.class);
    }
}
