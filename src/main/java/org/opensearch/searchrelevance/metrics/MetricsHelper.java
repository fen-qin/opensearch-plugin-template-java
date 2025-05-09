/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.metrics;

import static org.opensearch.searchrelevance.common.MetricsConstants.JUDGMENT_IDS;
import static org.opensearch.searchrelevance.common.PluginConstants.WILDCARD_QUERY_TEXT;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.searchrelevance.dao.EvaluationResultDao;
import org.opensearch.searchrelevance.dao.JudgmentDao;
import org.opensearch.searchrelevance.exception.SearchRelevanceException;
import org.opensearch.searchrelevance.metrics.judgments.BaseJudgmentsProcessor;
import org.opensearch.searchrelevance.metrics.judgments.JudgmentsProcessorFactory;
import org.opensearch.searchrelevance.metrics.judgments.LlmJudgmentsProcessor;
import org.opensearch.searchrelevance.ml.MLAccessor;
import org.opensearch.searchrelevance.model.ExperimentType;
import org.opensearch.searchrelevance.model.Judgment;
import org.opensearch.searchrelevance.shared.StashedThreadContext;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;

import reactor.util.annotation.NonNull;

/**
 * Manager for other local index operations.
 */
public class MetricsHelper {
    private static final Logger LOGGER = LogManager.getLogger(MetricsHelper.class);
    private final ThreadPool threadPool;  // Add this field

    private final ClusterService clusterService;
    private final Client client;
    private final MLAccessor mlAccessor;
    private final JudgmentDao judgmentDao;
    private final EvaluationResultDao evaluationResultDao;
    private final JudgmentsProcessorFactory judgmentsProcessorFactory;

    @Inject
    public MetricsHelper(
        @NonNull ClusterService clusterService,
        @NonNull Client client,
        @NonNull MLAccessor mlAccessor,
        @NonNull JudgmentDao judgmentDao,
        @NonNull EvaluationResultDao evaluationResultDao,
        ThreadPool threadPool
    ) {
        this.clusterService = clusterService;
        this.client = client;
        this.mlAccessor = mlAccessor;
        this.judgmentDao = judgmentDao;
        this.evaluationResultDao = evaluationResultDao;
        this.judgmentsProcessorFactory = new JudgmentsProcessorFactory(mlAccessor, judgmentDao, evaluationResultDao);
        this.threadPool = Objects.requireNonNull(threadPool, "threadPool must not be null");
        LOGGER.info("[METRICS-HELPER-INIT] MetricsHelper initialized with threadPool");
    }

    /**
     * Build metrics for all queryTexts with step listener
     */
    public void getMetricsAsync(
        Map<String, Object> results,
        List<String> queryTexts,
        List<List<String>> indexAndQueryBodies,
        int size,
        ExperimentType type,
        Map<String, Object> metadata,
        ActionListener<Map<String, Object>> stepListener
    ) {
        LOGGER.info("[METRICS-HELPER] Starting getMetricsAsync method");

        // Execute the async operation in the thread pool
        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
            try {
                LOGGER.info("[METRICS-HELPER] Executing in thread pool");
                // Initialize the results structure
                results.put("queryTexts", queryTexts);
                results.put("indexAndQueryBodies", indexAndQueryBodies);
                results.put("evaluation", new HashMap<String, Object>());

                if (queryTexts == null || queryTexts.isEmpty()) {
                    LOGGER.warn("[METRICS-HELPER] No query texts provided");
                    threadPool.executor(ThreadPool.Names.GENERIC).execute(() ->
                        stepListener.onResponse(results));
                    return;
                }

                LOGGER.info("[METRICS-HELPER] Processing {} query texts", queryTexts.size());
                AtomicInteger pendingTexts = new AtomicInteger(queryTexts.size());

                // Create judgment first
                BaseJudgmentsProcessor processor = judgmentsProcessorFactory.getProcessor(type);
                List<String> judgmentIds = processor.generateOrGetJudgmentIds(metadata);
                LOGGER.info("[METRICS-HELPER] Generated judgment IDs: {}", judgmentIds);

                // Add judgment IDs to results
                results.put(JUDGMENT_IDS, judgmentIds);

                for (String queryText : queryTexts) {
                    LOGGER.info("[METRICS-HELPER] Processing query text: {}", queryText);
                    processQueryText(queryText, type, metadata, indexAndQueryBodies, size,
                        results, pendingTexts, processor, stepListener);
                }

            } catch (Exception e) {
                LOGGER.error("[METRICS-HELPER] Error in getMetricsAsync", e);
                threadPool.executor(ThreadPool.Names.GENERIC).execute(() ->
                    stepListener.onFailure(e));
            }
        });
        LOGGER.info("[METRICS-HELPER] Submitted async task to thread pool");
    }

    private void processQueryText(
        String queryText,
        ExperimentType type,
        Map<String, Object> metadata,
        List<List<String>> indexAndQueryBodies,
        int size,
        Map<String, Object> results,
        AtomicInteger pendingTexts,
        BaseJudgmentsProcessor processor,
        ActionListener<Map<String, Object>> stepListener
    ) {
        LOGGER.info("[METRICS-HELPER] Starting processQueryText for: {}", queryText);
        try {
            getMetricsForQueryText(
                queryText,
                type,
                metadata,
                indexAndQueryBodies,
                size,
                ActionListener.wrap(
                    queryMetrics -> {
                        LOGGER.info("[METRICS-HELPER] Got metrics for query: {}", queryText);
                        try {
                            synchronized (results) {
                                Map<String, Object> evaluationMap = (Map<String, Object>) results.get("evaluation");
                                evaluationMap.put(queryText, queryMetrics.get("results"));
                            }

                            if (pendingTexts.decrementAndGet() == 0) {
                                LOGGER.info("[METRICS-HELPER] All queries processed, storing judgment");
                                storeJudgment(metadata, ActionListener.wrap(
                                    storedMetadata -> {
                                        LOGGER.info("[METRICS-HELPER] Judgment stored successfully");
                                        threadPool.executor(ThreadPool.Names.GENERIC).execute(() ->
                                            stepListener.onResponse(results));
                                    },
                                    error -> {
                                        LOGGER.error("[METRICS-HELPER] Failed to store judgment", error);
                                        threadPool.executor(ThreadPool.Names.GENERIC).execute(() ->
                                            stepListener.onFailure(error));
                                    }
                                ));
                            }
                        } catch (Exception e) {
                            LOGGER.error("[METRICS-HELPER] Error processing query results", e);
                            handleQueryFailure(queryText, results, pendingTexts, processor,
                                metadata, stepListener, e);
                        }
                    },
                    error -> {
                        LOGGER.error("[METRICS-HELPER] Error getting metrics for query", error);
                        handleQueryFailure(queryText, results, pendingTexts, processor,
                            metadata, stepListener, error);
                    }
                )
            );
        } catch (Exception e) {
            LOGGER.error("[METRICS-HELPER] Error in processQueryText", e);
            handleQueryFailure(queryText, results, pendingTexts, processor, metadata,
                stepListener, e);
        }
    }

    private void checkCompletion(
        AtomicInteger pendingTexts,
        Map<String, Object> results,
        ActionListener<Map<String, Object>> stepListener
    ) {
        if (pendingTexts.decrementAndGet() == 0) {
            LOGGER.debug("All queries processed. Final results: {}", results);
            stepListener.onResponse(results);
        }
    }

    /**
     * Get metrics for a single queryText.
     * @param queryText - queryText to be searched
     * @param indexAndQueryBodies - list of index + queryBody with wildcard queryText
     * @param k - number of documents to be returned
     * @return queryTextMetrics
     *   {
     *     "${queryText}": {
     *       "0": ["docId01", "docId02", ... ],  // for searchConfig at index 0
     *       "1": ["docId02", "docId01", ...],   // for searchConfig at index 1
     *       ...
     *       "pairwiseComparison"/"evaluation": {
     *         "precision": 0.9                  // aggregated metrics
     *       },
     *       "judgements": {
     *         "docId01": "${judgment_score}"    // doc level metrics
     *       }
     *     }
     *   }
     */
    public Map<String, Object> getMetricsForQueryText(
        final String queryText,
        final ExperimentType type,
        final Map<String, Object> metadata,
        final List<List<String>> indexAndQueryBodies,
        final int k,
        ActionListener<Map<String, Object>> listener
    ) {
        Map<String, Object> results = new HashMap<>();
        AtomicInteger pendingQueries = new AtomicInteger(indexAndQueryBodies.size());
        Map<String, Object> indexToDocIdMap = new ConcurrentHashMap<>();
        Set<Map<String, String>> unionHits = new HashSet<>();

        try {
            for (int i = 0; i < indexAndQueryBodies.size(); i++) {
                final List<String> currentIndexAndQueryBody = indexAndQueryBodies.get(i);
                String queryBody = currentIndexAndQueryBody.get(1).replace(WILDCARD_QUERY_TEXT, queryText);
                final int queryIndex = i;

                SearchRequest searchRequest = new SearchRequest(currentIndexAndQueryBody.get(0));
                SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();

                // Set the query and size
                sourceBuilder.query(QueryBuilders.wrapperQuery(queryBody));
                sourceBuilder.size(k);
                searchRequest.source(sourceBuilder);

                StashedThreadContext.run(client, () -> {
                    try {
                        client.search(searchRequest, new ActionListener<SearchResponse>() {
                            @Override
                            public void onResponse(SearchResponse response) {
                                try {
                                    if (response.getHits().getTotalHits().value() == 0) {
                                        LOGGER.warn("No hits found for query index: {}", queryIndex);
                                        indexToDocIdMap.put(String.valueOf(queryIndex), Collections.emptyList());
                                    } else {
                                        SearchHit[] hits = response.getHits().getHits();

                                        List<String> docIds = Arrays.stream(hits).map(SearchHit::getId).collect(Collectors.toList());
                                        indexToDocIdMap.put(String.valueOf(queryIndex), docIds);

                                        Arrays.stream(hits).forEach(hit -> {
                                            Map<String, String> hitMap = new HashMap<>();
                                            hitMap.put("_id", hit.getId());
                                            hitMap.put("_index", hit.getIndex());
                                            hitMap.put("_source", hit.getSourceAsString());
                                            unionHits.add(hitMap);
                                        });
                                    }
                                } catch (Exception e) {
                                    LOGGER.error("Error processing response for query index: " + queryIndex, e);
                                    indexToDocIdMap.put(String.valueOf(queryIndex), Collections.singletonList("Error: " + e.getMessage()));
                                } finally {
                                    if (pendingQueries.decrementAndGet() == 0) {
                                        processQueryTextMetrics(indexToDocIdMap, type, metadata, results, queryText, unionHits, listener);
                                    }
                                }
                            }

                            @Override
                            public void onFailure(Exception e) {
                                LOGGER.error("Search failed for query index: " + queryIndex, e);
                                indexToDocIdMap.put(String.valueOf(queryIndex), Collections.singletonList("Error: " + e.getMessage()));
                                if (pendingQueries.decrementAndGet() == 0) {
                                    processQueryTextMetrics(indexToDocIdMap, type, metadata, results, queryText, unionHits, listener);
                                }
                            }
                        });
                    } catch (Exception e) {
                        LOGGER.error("Failed to execute search for query index: " + queryIndex, e);
                        indexToDocIdMap.put(String.valueOf(queryIndex), Collections.singletonList("Error: " + e.getMessage()));
                        if (pendingQueries.decrementAndGet() == 0) {
                            processQueryTextMetrics(indexToDocIdMap, type, metadata, results, queryText, unionHits, listener);
                        }
                    }
                });
            }

        } catch (Exception e) {
            LOGGER.error("Error initiating searches for query text: " + queryText, e);
            listener.onFailure(new SearchRelevanceException("Failed to initiate searches", e, RestStatus.INTERNAL_SERVER_ERROR));
        }
        return results;
    }

    /**
     * process query text level metrics
     */
    private void processQueryTextMetrics(
        Map<String, Object> indexToDocIdMap,
        ExperimentType type,
        Map<String, Object> metadata,
        Map<String, Object> results,
        String queryText,
        Set<Map<String, String>> unionHits,
        ActionListener<Map<String, Object>> listener
    ) {
        try {
            metadata.put("indexToDocIdMap", indexToDocIdMap);
            LOGGER.debug("Processing metrics for query: {} with hits: {}", queryText, unionHits.size());

            BaseJudgmentsProcessor judgmentsProcessor = judgmentsProcessorFactory.getProcessor(type);
            judgmentsProcessor.processJudgments(
                metadata,
                unionHits,
                queryText,
                new ActionListener<Map<String, Object>>() {
                    @Override
                    public void onResponse(Map<String, Object> judgmentResult) {
                        LOGGER.debug("Judgment processing completed for query: {} with result: {}",
                            queryText, judgmentResult);
                        listener.onResponse(judgmentResult);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        LOGGER.error("Judgment processing failed for query: {}", queryText, e);
                        listener.onResponse(Collections.singletonMap("results",
                            Collections.singletonMap("error", e.getMessage())));
                    }
                }
            );
        } catch (Exception e) {
            LOGGER.error("Error in processQueryTextMetrics for query: {}", queryText, e);
            listener.onResponse(Collections.singletonMap("results",
                Collections.singletonMap("error", e.getMessage())));
        }
    }

    private void handleQueryFailure(
        String queryText,
        Map<String, Object> results,
        AtomicInteger pendingTexts,
        BaseJudgmentsProcessor processor,
        Map<String, Object> metadata,
        ActionListener<Map<String, Object>> stepListener,
        Exception error
    ) {
        LOGGER.error("[METRICS-HELPER] Handling failure for query: {}", queryText, error);

        try {
            synchronized (results) {
                Map<String, Object> evaluationMap = (Map<String, Object>) results.get("evaluation");
                evaluationMap.put(queryText, Collections.singletonMap(
                    "error",
                    "Processing failed: " + error.getMessage()
                ));
            }

            if (pendingTexts.decrementAndGet() == 0) {
                LOGGER.info("[METRICS-HELPER] All queries processed (with failures). Storing judgment.");
                storeJudgment(metadata, new ActionListener<Map<String, Object>>() {
                    @Override
                    public void onResponse(Map<String, Object> storedMetadata) {
                        LOGGER.info("[METRICS-HELPER] Judgment stored successfully despite failures");
                        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                            try {
                                stepListener.onResponse(results);
                            } catch (Exception e) {
                                LOGGER.error("[METRICS-HELPER] Error in final response callback", e);
                                stepListener.onFailure(e);
                            }
                        });
                    }

                    @Override
                    public void onFailure(Exception e) {
                        LOGGER.error("[METRICS-HELPER] Failed to store judgment after query failures", e);
                        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                            try {
                                // Still return results even if judgment storage failed
                                results.put("judgmentStorageError", e.getMessage());
                                stepListener.onResponse(results);
                            } catch (Exception ex) {
                                LOGGER.error("[METRICS-HELPER] Error in failure callback", ex);
                                stepListener.onFailure(ex);
                            }
                        });
                    }
                });
            }
        } catch (Exception e) {
            LOGGER.error("[METRICS-HELPER] Error handling query failure", e);
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() ->
                stepListener.onFailure(new SearchRelevanceException(
                    "Failed to handle query failure: " + e.getMessage(),
                    e,
                    RestStatus.INTERNAL_SERVER_ERROR
                ))
            );
        }
    }

    private void storeJudgment(Map<String, Object> metadata, ActionListener<Map<String, Object>> listener) {
        LOGGER.debug("[STORE JUDGMENT] metadata: " + metadata);
        Judgment existingJudgment = (Judgment) metadata.get("existingJudgment");
        LOGGER.debug("[STORE JUDGMENT] existingJudgment: " + existingJudgment);
        if (existingJudgment != null) {
            LOGGER.debug("Storing judgment with ID: {}", existingJudgment.id());
            judgmentDao.putJudgement(existingJudgment, new ActionListener<IndexResponse>() {
                @Override
                public void onResponse(IndexResponse indexResponse) {
                    LOGGER.debug("Successfully stored judgment: {}", existingJudgment.id());
                    listener.onResponse(metadata);
                }

                @Override
                public void onFailure(Exception e) {
                    LOGGER.error("Failed to store judgment: {}", existingJudgment.id(), e);
                    listener.onFailure(e);
                }
            });
        } else {
            LOGGER.error("No existing judgment found in metadata");
            listener.onFailure(new IllegalStateException("No existing judgment found in metadata"));
        }
    }

}
