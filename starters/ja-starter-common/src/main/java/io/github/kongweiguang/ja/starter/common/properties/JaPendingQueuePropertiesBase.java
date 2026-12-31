/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.governance.PendingQueuePolicy;

/**
 * Memory bounds enforced on per-session steering and follow-up message queues.
 *
 * @author kongweiguang
 */
public class JaPendingQueuePropertiesBase {
    private int maxItems = PendingQueuePolicy.defaults().maxItems();
    private long maxBytes = PendingQueuePolicy.defaults().maxBytes();

    /** Converts bound settings to core's immutable {@link PendingQueuePolicy}. */
    public PendingQueuePolicy toPendingQueuePolicy() {
        return new PendingQueuePolicy(maxItems, maxBytes);
    }

    /** Returns the maximum number of queued pending messages. */
    public int getMaxItems() {
        return maxItems;
    }

    /** Sets the maximum number of queued pending messages. */
    public void setMaxItems(int maxItems) {
        this.maxItems = maxItems;
    }

    /** Returns the maximum cumulative payload bytes permitted in a pending queue. */
    public long getMaxBytes() {
        return maxBytes;
    }

    /** Sets the maximum cumulative payload bytes permitted in a pending queue. */
    public void setMaxBytes(long maxBytes) {
        this.maxBytes = maxBytes;
    }
}
