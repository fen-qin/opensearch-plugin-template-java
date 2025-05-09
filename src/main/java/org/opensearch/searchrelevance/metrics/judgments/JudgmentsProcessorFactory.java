/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.metrics.judgments;

import org.opensearch.common.inject.Inject;
import org.opensearch.searchrelevance.dao.EvaluationResultDao;
import org.opensearch.searchrelevance.dao.JudgmentDao;
import org.opensearch.searchrelevance.ml.MLAccessor;
import org.opensearch.searchrelevance.model.ExperimentType;

public class JudgmentsProcessorFactory {
    private final MLAccessor mlAccessor;
    private final JudgmentDao judgmentDao;
    private final EvaluationResultDao evaluationResultDao;

    @Inject
    public JudgmentsProcessorFactory(MLAccessor mlAccessor, JudgmentDao judgmentDao, EvaluationResultDao evaluationResultDao) {
        this.mlAccessor = mlAccessor;
        this.judgmentDao = judgmentDao;
        this.evaluationResultDao = evaluationResultDao;
    }

    public BaseJudgmentsProcessor getProcessor(ExperimentType type) {  // Return type changed to BaseJudgmentsProcessor
        return switch (type) {
            case LLM_EVALUATION -> new LlmJudgmentsProcessor(mlAccessor, judgmentDao, evaluationResultDao);
            case UBI_EVALUATION -> new UbiJudgmentsProcessor(judgmentDao, evaluationResultDao);
            default -> throw new IllegalArgumentException("Unsupported experiment type: " + type);
        };
    }
}
