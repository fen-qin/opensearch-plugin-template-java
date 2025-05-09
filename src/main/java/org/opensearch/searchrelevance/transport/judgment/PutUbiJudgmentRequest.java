/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.transport.judgment;

import java.io.IOException;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

public class PutUbiJudgmentRequest extends ActionRequest {
    private String name;
    private String type;
    private String generator;

    public PutUbiJudgmentRequest(String name, String type, String generator) {
        this.name = name;
        this.type = type;
        this.generator = generator;
    }

    public PutUbiJudgmentRequest(StreamInput in) throws IOException {
        super(in);
        this.name = in.readString();
        this.type = in.readString();
        this.generator = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(name);
        out.writeString(type);
        out.writeString(generator);
    }

    public String getName() {
        return name;
    }

    public String getType() {
        return type;
    }

    public String getGenerator() {
        return generator;
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
