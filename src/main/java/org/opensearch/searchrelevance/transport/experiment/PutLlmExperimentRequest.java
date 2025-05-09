/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.transport.experiment;

import java.io.IOException;
import java.util.List;

import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.searchrelevance.model.ExperimentType;

import reactor.util.annotation.NonNull;

public class PutLlmExperimentRequest extends PutExperimentRequest {
    private final String modelId;
    private final List<String> judgmentList;

    public PutLlmExperimentRequest(
        @NonNull ExperimentType type,
        @NonNull String querySetId,
        @NonNull List<String> searchConfigurationList,
        List<String> judgmentList,
        int size,
        @NonNull String modelId
    ) {
        super(type, querySetId, searchConfigurationList, size);
        this.modelId = modelId;
        this.judgmentList = judgmentList;
    }

    public PutLlmExperimentRequest(StreamInput in) throws IOException {
        super(in);
        this.modelId = in.readString();
        this.judgmentList = in.readOptionalStringList();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(modelId);
        out.writeOptionalStringArray(judgmentList.toArray(new String[0]));

    }

    @Override
    public List<String> getJudgmentList() {
        return judgmentList;
    }

    public String getModelId() {
        return modelId;
    }
}
