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

public class PutUbiExperimentRequest extends PutExperimentRequest {
    private final List<String> judgmentList;

    public PutUbiExperimentRequest(
        @NonNull ExperimentType type,
        @NonNull String querySetId,
        @NonNull List<String> searchConfigurationList,
        int size,
        @NonNull List<String> judgmentList
    ) {
        super(type, querySetId, searchConfigurationList, size);
        this.judgmentList = judgmentList;
    }

    public PutUbiExperimentRequest(StreamInput in) throws IOException {
        super(in);
        this.judgmentList = in.readStringList();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeStringArray(judgmentList.toArray(new String[0]));
    }

    @Override
    public List<String> getJudgmentList() {
        return judgmentList;
    }
}
