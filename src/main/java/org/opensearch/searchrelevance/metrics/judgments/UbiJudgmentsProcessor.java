/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.metrics.judgments;

import static org.opensearch.searchrelevance.common.MetricsConstants.JUDGMENT_IDS;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.SearchHit;
import org.opensearch.searchrelevance.dao.EvaluationResultDao;
import org.opensearch.searchrelevance.dao.JudgmentDao;
import org.opensearch.searchrelevance.exception.SearchRelevanceException;
import org.opensearch.searchrelevance.model.JudgmentType;

public class UbiJudgmentsProcessor extends BaseJudgmentsProcessor {
    private static final Logger LOGGER = LogManager.getLogger(UbiJudgmentsProcessor.class);

    private JudgmentDao judgmentDao;
    @Inject
    public UbiJudgmentsProcessor(JudgmentDao judgmentDao, EvaluationResultDao evaluationResultDao) {
        super(evaluationResultDao);
        this.judgmentDao = judgmentDao;
    }

    @Override
    protected Map<String, Double> generateDocScores(
        Map<String, Object> metadata,
        Set<Map<String, String>> unionHits,
        String queryText,
        ActionListener<Map<String, Object>> listener
    ) {
        List<String> judgmentIds = (List<String>) metadata.get(JUDGMENT_IDS);
        LOGGER.debug("Calculating UBI evaluation with judgmentIds: {}", judgmentIds);

        if (judgmentIds == null || judgmentIds.isEmpty()) {
            throw new SearchRelevanceException("Judgment IDs must not be null or empty for UBI evaluation", RestStatus.BAD_REQUEST);
        }

        Map<String, Double> docIdToScore = new HashMap<>();
        CompletableFuture<Map<String, Double>> future = new CompletableFuture<>();

        // Process each judgment ID
        AtomicInteger pendingJudgments = new AtomicInteger(judgmentIds.size());

        for (String judgmentId : judgmentIds) {
            judgmentDao.getJudgment(judgmentId, ActionListener.wrap(searchResponse -> {
                try {
                    if (searchResponse.getHits().getHits().length > 0) {
                        SearchHit hit = searchResponse.getHits().getHits()[0];
                        Map<String, Object> source = hit.getSourceAsMap();

                        // Extract judgment scores for the current query text
                        @SuppressWarnings("unchecked")
                        Map<String, Map<String, String>> judgmentScores = (Map<String, Map<String, String>>) source.get("judgmentScores");

                        if (judgmentScores != null && judgmentScores.containsKey(queryText)) {
                            Map<String, String> scores = judgmentScores.get(queryText);
                            scores.forEach((docId, score) -> docIdToScore.put(docId, Double.parseDouble(score)));
                        }
                    }
                } catch (Exception e) {
                    LOGGER.error("Error processing judgment {}", judgmentId, e);
                } finally {
                    if (pendingJudgments.decrementAndGet() == 0) {
                        future.complete(docIdToScore);
                        listener.onResponse(Collections.singletonMap("scores", docIdToScore));
                    }
                }
            }, e -> {
                LOGGER.error("Failed to fetch judgment {}", judgmentId, e);
                if (pendingJudgments.decrementAndGet() == 0) {
                    future.complete(docIdToScore);
                    listener.onResponse(Collections.singletonMap("scores", docIdToScore));
                }
            }));
        }

        try {
            // Wait for all judgments to be processed with timeout
            return future.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new SearchRelevanceException("Failed to fetch judgments: " + e.getMessage(), RestStatus.INTERNAL_SERVER_ERROR);
        }
    }

    @Override
    protected JudgmentType getJudgmentType() {
        return JudgmentType.UBI_JUDGMENT;
    }

    @Override
    public List<String> generateOrGetJudgmentIds(Map<String, Object> metadata) {
        List<String> judgmentIds = (List<String>) metadata.get(JUDGMENT_IDS);
        if (judgmentIds == null || judgmentIds.isEmpty()) {
            throw new SearchRelevanceException("UBI evaluation requires existing judgment IDs", RestStatus.BAD_REQUEST);
        }
        return judgmentIds;
    }

    /**
     * Helper method to extract document scores from a judgment response
     */
    private void processJudgmentResponse(SearchResponse response, String queryText, Map<String, Double> docIdToScores) {
        if (response.getHits().getHits().length > 0) {
            SearchHit hit = response.getHits().getHits()[0];
            Map<String, Object> source = hit.getSourceAsMap();

            @SuppressWarnings("unchecked")
            Map<String, Map<String, String>> judgmentScores = (Map<String, Map<String, String>>) source.get("judgmentScores");

            if (judgmentScores != null && judgmentScores.containsKey(queryText)) {
                Map<String, String> scores = judgmentScores.get(queryText);
                scores.forEach((docId, score) -> docIdToScores.put(docId, Double.parseDouble(score)));
            }
        }
    }
}
