/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.metrics.judgments;

import static org.opensearch.searchrelevance.metrics.EvaluationMetrics.calculateEvaluationMetrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.searchrelevance.dao.EvaluationResultDao;
import org.opensearch.searchrelevance.dao.JudgmentDao;
import org.opensearch.searchrelevance.exception.SearchRelevanceException;
import org.opensearch.searchrelevance.model.EvaluationResult;
import org.opensearch.searchrelevance.model.Judgment;
import org.opensearch.searchrelevance.model.JudgmentType;
import org.opensearch.searchrelevance.utils.TimeUtils;

public abstract class BaseJudgmentsProcessor {
    private static final Logger LOGGER = LogManager.getLogger(BaseJudgmentsProcessor.class);

    private final EvaluationResultDao evaluationResultDao;

    @Inject
    public BaseJudgmentsProcessor(EvaluationResultDao evaluationResultDao) {
        this.evaluationResultDao = evaluationResultDao;
    }

    /**
     * function to process judgments and store under experiment results field.
     * @param metadata - metadata for processing, e.g: llm -> modelId; ubi -> judgmentIds
     * @param unionHits - a union of Hits returned from all search configs for the given queryText.
     * @param queryText - the given queryText.
     * @param listener - async action.
     * @return
     * {
     *     "judgmentIDs": [],                  // fetch or generated
     *     "results": {                       // Search configuration evaluation results
     *         "${queryText}": {
     *             "${searchConfigurationId}": "$evaluationResultId"
     *         }
     *     }
     * }
     */
    public Map<String, Object> processJudgments(
        Map<String, Object> metadata,
        Set<Map<String, String>> unionHits,
        String queryText,
        ActionListener<Map<String, Object>> listener
    ) {
        try {
            Map<String, Double> docIdToScore = generateDocScores(metadata, unionHits, queryText, listener);

            // Get judgment IDs and update metadata's judgmentList
            List<String> judgmentIds = generateOrGetJudgmentIds(metadata);
            updateJudgmentList(metadata, judgmentIds);

            return processJudgmentsWithEvaluation(metadata, queryText, listener, docIdToScore);
        } catch (Exception ex) {
            LOGGER.error("Error processing judgments", ex);
            listener.onFailure(ex);
            throw new SearchRelevanceException("Failed to process judgments", ex, RestStatus.INTERNAL_SERVER_ERROR);
        }
    }

    protected abstract Map<String, Double> generateDocScores(
        Map<String, Object> metadata,
        Set<Map<String, String>> unionHits,
        String queryText,
        ActionListener<Map<String, Object>> listener
    );

    protected abstract JudgmentType getJudgmentType();

    public abstract List<String> generateOrGetJudgmentIds(Map<String, Object> metadata);

    private void updateJudgmentList(Map<String, Object> metadata, List<String> judgmentIds) {
        @SuppressWarnings("unchecked")
        List<String> judgmentList = (List<String>) metadata.getOrDefault("judgmentList", new ArrayList<>());

        // Add new judgment IDs to the list if they don't exist
        for (String judgmentId : judgmentIds) {
            if (!judgmentList.contains(judgmentId)) {
                judgmentList.add(judgmentId);
            }
        }

        metadata.put("judgmentList", judgmentList);
    }

    private Map<String, Object> processJudgmentsWithEvaluation(
        Map<String, Object> metadata,
        String queryText,
        ActionListener<Map<String, Object>> listener,
        Map<String, Double> docIdToScores
    ) {
        try {
            // Get the judgment IDs from metadata
            List<String> judgmentIds = (List<String>) metadata.get("judgmentList");

            // Generate evaluation results for each search configuration
            Map<String, String> configEvaluations = generateEvaluations(
                metadata,
                queryText,
                judgmentIds,
                docIdToScores,
                listener
            );

            // Return only the evaluation results mapped by query text
            return Collections.singletonMap("results", Collections.singletonMap(queryText, configEvaluations));
        } catch (Exception e) {
            LOGGER.error("Error processing judgments with evaluation", e);
            return Collections.singletonMap("error", e.getMessage());
        }
    }

    private Map<String, String> generateEvaluations(
        Map<String, Object> metadata,
        String queryText,
        List<String> judgmentIds,
        Map<String, Double> docIdToScores,
        ActionListener<Map<String, Object>> listener
    ) {
        Map<String, String> configEvaluations = new HashMap<>();
        Map<String, List<String>> indexToDocIdMap = (Map<String, List<String>>) metadata.get("indexToDocIdMap");

        AtomicInteger pendingEvaluations = new AtomicInteger(indexToDocIdMap.size());
        CompletableFuture<Void> allEvaluations = new CompletableFuture<>();

        for (Map.Entry<String, List<String>> entry : indexToDocIdMap.entrySet()) {
            String configId = entry.getKey();
            List<String> docIds = entry.getValue();

            String evaluationId = UUID.randomUUID().toString();
            Map<String, Double> metrics = calculateEvaluationMetrics(docIds, docIdToScores);

            EvaluationResult evaluationResult = new EvaluationResult(
                evaluationId,
                TimeUtils.getTimestamp(),
                configId,
                queryText,
                judgmentIds,
                docIds,
                metrics
            );

            evaluationResultDao.putEvaluationResult(evaluationResult, new ActionListener<>() {
                @Override
                public void onResponse(Object response) {
                    configEvaluations.put(configId, evaluationId);
                    if (pendingEvaluations.decrementAndGet() == 0) {
                        allEvaluations.complete(null);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    LOGGER.error("Failed to store evaluation for config {}", configId, e);
                    configEvaluations.put(configId, "Error: " + e.getMessage());
                    if (pendingEvaluations.decrementAndGet() == 0) {
                        allEvaluations.complete(null);
                    }
                }
            });
        }

        try {
            // Wait for all evaluations to complete
            allEvaluations.get(30, TimeUnit.SECONDS);
            return configEvaluations;
        } catch (Exception e) {
            throw new SearchRelevanceException(
                "Failed to generate evaluations: " + e.getMessage(),
                RestStatus.INTERNAL_SERVER_ERROR
            );
        }
    }

}
