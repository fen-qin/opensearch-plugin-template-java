/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.searchrelevance.action.judgment;

import java.io.IOException;

import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.searchrelevance.transport.judgment.PutUbiJudgmentRequest;
import org.opensearch.test.OpenSearchTestCase;

public class PutJudgmentActionTests extends OpenSearchTestCase {

    public void testStreams() throws IOException {
        PutUbiJudgmentRequest request = new PutUbiJudgmentRequest("name", "type", "generator");
        BytesStreamOutput output = new BytesStreamOutput();
        request.writeTo(output);
        StreamInput in = StreamInput.wrap(output.bytes().toBytesRef().bytes);
        PutUbiJudgmentRequest serialized = new PutUbiJudgmentRequest(in);
        assertEquals("name", serialized.getName());
        assertEquals("type", serialized.getType());
        assertEquals("generator", serialized.getGenerator());
    }

    public void testRequestValidation() {
        PutUbiJudgmentRequest request = new PutUbiJudgmentRequest("name", "type", "generator");
        assertNull(request.validate());
    }
}
