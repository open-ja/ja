/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.profile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.kongweiguang.ja.ai.error.JaException;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for explicit authorization scope algebra.
 *
 * @author kongweiguang
 */
class AccessScopeTest {
    /** Verifies factories, normalization, immutability, and permit decisions. */
    @Test
    void factoriesNormalizeEmptyAndRejectInvalidIds() {
        assertSame(AccessScope.none(), AccessScope.only(Set.of()));
        assertTrue(AccessScope.all().isAll());
        assertTrue(AccessScope.none().isNone());
        assertTrue(AccessScope.all().permits("anything"));
        assertFalse(AccessScope.none().permits("anything"));

        AccessScope only = AccessScope.only(Set.of("read", "search"));
        assertEquals(AccessScope.Mode.ONLY, only.mode());
        assertEquals(Set.of("read", "search"), only.allowedIds());
        assertTrue(only.permits("read"));
        assertFalse(only.permits("delete"));
        assertThrows(UnsupportedOperationException.class, () -> only.allowedIds().add("delete"));
        assertThrows(JaException.class, () -> AccessScope.only(Set.of(" ")));
        assertThrows(NullPointerException.class, () -> AccessScope.only(null));
        assertThrows(NullPointerException.class, () -> only.permits(null));
    }

    /** Verifies intersection never turns disjoint or revoked allowlists into allow-all. */
    @Test
    void intersectionAndSubsetPreserveDenyAll() {
        AccessScope read = AccessScope.only(Set.of("read"));
        AccessScope search = AccessScope.only(Set.of("search"));
        AccessScope both = AccessScope.only(Set.of("read", "search"));

        assertSame(read, AccessScope.all().intersect(read));
        assertSame(read, read.intersect(AccessScope.all()));
        assertSame(AccessScope.none(), AccessScope.none().intersect(AccessScope.all()));
        assertSame(AccessScope.none(), read.intersect(search));
        assertEquals(AccessScope.only(Set.of("read")), both.intersect(read));
        assertTrue(AccessScope.none().isSubsetOf(read));
        assertTrue(read.isSubsetOf(AccessScope.all()));
        assertTrue(read.isSubsetOf(both));
        assertFalse(both.isSubsetOf(read));
        assertFalse(AccessScope.all().isSubsetOf(read));
        assertTrue(AccessScope.all().isSubsetOf(AccessScope.all()));
        assertThrows(NullPointerException.class, () -> read.intersect(null));
        assertThrows(NullPointerException.class, () -> read.isSubsetOf(null));
    }

    /** Verifies empty allowlist builder setters fail closed to NONE instead of ALL. */
    @Test
    void emptyBuilderAllowlistsFailClosedToNone() {
        RunProfile profile = RunProfile.builder("fail-closed", io.github.kongweiguang.ja.ai.model.ModelRef.mock("m"))
                .allowedTools(Set.of())
                .mcpServerIds(Set.of())
                .build();
        assertSame(AccessScope.none(), profile.toolScope());
        assertSame(AccessScope.none(), profile.mcpServerScope());
        assertFalse(profile.toolScope().permits("tool"));
        assertFalse(profile.mcpServerScope().permits("srv"));

        RunProfile defaulted = RunProfile.defaults("default-open", io.github.kongweiguang.ja.ai.model.ModelRef.mock("m"));
        assertSame(AccessScope.all(), defaulted.toolScope());
        assertSame(AccessScope.all(), defaulted.mcpServerScope());
    }
}
