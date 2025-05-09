/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.metrics.judgments;

import static org.opensearch.searchrelevance.common.MLConstants.sanitizeLLMResponse;
import static org.opensearch.searchrelevance.common.MetricsConstants.JUDGMENT_IDS;
import static org.opensearch.searchrelevance.common.MetricsConstants.MODEL_ID;
import static org.opensearch.searchrelevance.model.Judgment.JUDGMENT_SCORES;

import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.searchrelevance.dao.EvaluationResultDao;
import org.opensearch.searchrelevance.dao.JudgmentDao;
import org.opensearch.searchrelevance.exception.SearchRelevanceException;
import org.opensearch.searchrelevance.ml.MLAccessor;
import org.opensearch.searchrelevance.model.Judgment;
import org.opensearch.searchrelevance.model.JudgmentType;
import org.opensearch.searchrelevance.utils.TimeUtils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

public class LlmJudgmentsProcessor extends BaseJudgmentsProcessor {
    private static final Logger LOGGER = LogManager.getLogger(LlmJudgmentsProcessor.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int MAX_RETRY_NUMBER = 3;
    private final MLAccessor mlAccessor;
    private final JudgmentDao judgmentDao;


    @Inject
    public LlmJudgmentsProcessor(MLAccessor mlAccessor, JudgmentDao judgmentDao, EvaluationResultDao evaluationResultDao) {
        super(evaluationResultDao);
        this.mlAccessor = mlAccessor;
        this.judgmentDao = judgmentDao;
    }

    // Example of expected output from processJudgments:
    /*
    Input:
    - queryText: "apple"
    - metadata: contains indexToDocIdMap with search configurations "001" and "002"

    Output:
    {
        "judgmentIDs": ["uuid001"],
        "results": {
            "apple": {
                "001": "evaluation_id_UUID1",
                "002": "evaluation_id_UUID2"
            }
        }
    }

    And it will create/update these documents in storage:

    1. Judgment Document:
    {
        "judgment_id": "uuid001",
        "type": "llm_judgment",
        "metadata": {
            "model_id": "xxxx"
        },
        "name": "LLM Evaluation 2025-05-09",
        "judgmentScores": {
            "apple": {
                "docID0001": "0.9",
                "docID0022": "0.85"
            }
        }
    }

    2. Evaluation Documents:
    {
        "evaluation_id": "evaluation_id_UUID1",
        "searchConfigurationId": "001",
        "searchText": "apple",
        "judgmentId": ["uuid001"],
        "documentIds": ["docID0001", "docID0022"],
        "metrics": {
            "precision@5": "0.8",
            "precision@10": "0.75",
            "ndcg": "0.85",
            "map": "0.82"
        }
    }
    */
    @Override
    public Map<String, Double> generateDocScores(
        Map<String, Object> metadata,
        Set<Map<String, String>> unionHits,
        String queryText,
        ActionListener<Map<String, Object>> listener
    ) {
        String modelId = (String) metadata.get(MODEL_ID);
        LOGGER.debug("calculating LLM evaluation with modelId: {} and unionHits: {}", modelId, unionHits);

        Map<String, Double> docIdToScore = new HashMap<>();
        predictWithRetry(queryText, modelId, unionHits, docIdToScore, metadata, listener, 0);
        return docIdToScore;
    }

    @Override
    public JudgmentType getJudgmentType() {
        return JudgmentType.LLM_JUDGMENT;
    }

    @Override
    public List<String> generateOrGetJudgmentIds(Map<String, Object> metadata) {
        LOGGER.debug("Generating or getting judgment IDs for LLM judgments");

        if (metadata.containsKey(JUDGMENT_IDS)) {
            List<String> existingIds = (List<String>) metadata.get(JUDGMENT_IDS);
            if (existingIds != null && !existingIds.isEmpty()) {
                Judgment existingJudgment = (Judgment) metadata.get("existingJudgment");
                if (existingJudgment == null) {
                    // If we have IDs but no judgment object, create it
                    existingJudgment = new Judgment(
                        existingIds.get(0),
                        TimeUtils.getTimestamp(),
                        "LLM Evaluation " + new Date(),
                        getJudgmentType(),
                        new HashMap<>(metadata),
                        new HashMap<>()
                    );
                    metadata.put("existingJudgment", existingJudgment);
                }
                return existingIds;
            }
        }
        // Generate new judgment ID and create initial judgment document
        String newJudgmentId = UUID.randomUUID().toString();
        LOGGER.debug("Generated new judgment ID: {}", newJudgmentId);

        if (!metadata.containsKey("existingJudgment")) {
            Judgment newJudgment = new Judgment(
                newJudgmentId,
                TimeUtils.getTimestamp(),
                "LLM Evaluation " + new Date(),
                getJudgmentType(),
                metadata,
                new HashMap<>() // for judgmentScores
            );
            metadata.put("existingJudgment", newJudgment);
            LOGGER.debug("Created new judgment: {}", newJudgment);
        }

        List<String> judgmentIds = Collections.singletonList(newJudgmentId);
        metadata.put(JUDGMENT_IDS, judgmentIds);  // Ensure this is added to metadata
        return judgmentIds;
    }

    private void predictWithRetry(
        String queryText,
        String modelId,
        Set<Map<String, String>> unionHits,
        Map<String, Double> docIdToScore,
        Map<String, Object> metadata,
        ActionListener<Map<String, Object>> listener,
        int retryCount
    ) {
        mlAccessor.predict(modelId, queryText, null, unionHits.stream().toList(), ActionListener.wrap(response -> {
            if (response == null) {
                handleError(
                    queryText,
                    modelId,
                    unionHits,
                    docIdToScore,
                    metadata,
                    listener,
                    retryCount,
                    new SearchRelevanceException("ML prediction returned null output", RestStatus.INTERNAL_SERVER_ERROR)
                );
                return;
            }

            try {
                String sanitizedResponse = sanitizeLLMResponse(response);
                List<Map<String, Object>> scores = OBJECT_MAPPER.readValue(
                    sanitizedResponse,
                    new TypeReference<List<Map<String, Object>>>() {
                    }
                );

                for (Map<String, Object> score : scores) {
                    String id = (String) score.get("id");
                    Double ratingScore = ((Number) score.get("rating_score")).doubleValue();
                    docIdToScore.put(id, ratingScore);
                }

                // Update successful score to judgment
                updateJudgmentScores(queryText, docIdToScore, metadata);

                // Notify listener of success
                listener.onResponse(Collections.singletonMap("scores", docIdToScore));
            } catch (Exception e) {
                handleError(
                    queryText,
                    modelId,
                    unionHits,
                    docIdToScore,
                    metadata,
                    listener,
                    retryCount,
                    new SearchRelevanceException(
                        "Failed to parse ML prediction response: " + e.getMessage(),
                        RestStatus.INTERNAL_SERVER_ERROR
                    )
                );
            }
        },
            e -> handleError(
                queryText,
                modelId,
                unionHits,
                docIdToScore,
                metadata,
                listener,
                retryCount,
                new SearchRelevanceException("ML prediction failed: " + e.getMessage(), RestStatus.INTERNAL_SERVER_ERROR)
            )
        ));
    }

    private void handleError(
        String queryText,
        String modelId,
        Set<Map<String, String>> unionHits,
        Map<String, Double> docIdToScore,
        Map<String, Object> metadata,
        ActionListener<Map<String, Object>> listener,
        int retryCount,
        SearchRelevanceException exception
    ) {
        if (retryCount < MAX_RETRY_NUMBER) {
            // Retry with exponential backoff
            long delay = (long) Math.pow(2, retryCount) * 1000;
            LOGGER.debug("Retrying prediction after {} ms (attempt {}/{})", delay, retryCount + 1, MAX_RETRY_NUMBER);

            try {
                Thread.sleep(delay);
                predictWithRetry(queryText, modelId, unionHits, docIdToScore, metadata, listener, retryCount + 1);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                listener.onFailure(exception);
            }
        } else {
            LOGGER.error("Failed to get prediction after {} attempts", MAX_RETRY_NUMBER);
            listener.onFailure(exception);
        }
    }

    private void updateJudgmentScores(String queryText, Map<String, Double> docIdToScore, Map<String, Object> metadata) {
        Judgment existingJudgment = (Judgment) metadata.get("existingJudgment");
        if (existingJudgment != null) {
            Map<String, Map<String, Double>> judgmentScores = existingJudgment.judgmentScores();
            judgmentScores.put(queryText, docIdToScore);
            LOGGER.debug("Updated judgment scores for queryText: {}", queryText);
        } else {
            LOGGER.error("Existing judgment not found in metadata");
        }
    }
}
