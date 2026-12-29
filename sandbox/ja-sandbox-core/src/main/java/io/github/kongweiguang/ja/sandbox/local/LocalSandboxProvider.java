/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.local;

import io.github.kongweiguang.ja.agent.session.SessionKey;
import io.github.kongweiguang.ja.agent.tool.ToolCallContext;
import io.github.kongweiguang.ja.sandbox.Sandbox;
import io.github.kongweiguang.ja.sandbox.SandboxException;
import io.github.kongweiguang.ja.sandbox.SandboxPolicy;
import io.github.kongweiguang.ja.sandbox.SandboxProvider;
import io.github.kongweiguang.ja.ai.stream.CancellationToken;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/**
 * Pure JDK {@link SandboxProvider} backed by host directories and {@link LocalPathPolicy}.
 *
 * <p><strong>Isolation semantics:</strong> In {@link LocalPathPolicy.Mode#SANDBOXED} mode, every
 * {@link SessionKey} maps to its own subdirectory named solely by a length-prefixed SHA-256 digest
 * of {@code (tenantId, userId, sessionId)}. Raw identifiers are never concatenated into filesystem
 * paths, blocking directory traversal and cross-tenant collisions even for hostile session keys.
 * Session directories are additionally verified not to be symlinks or junctions redirecting into
 * another session's partition.
 *
 * <p>In {@link LocalPathPolicy.Mode#ROOTED} mode, workspaces share the explicitly whitelisted host
 * roots configured on the provider with <em>no</em> per-session directory isolation; all sessions
 * resolved through the same rooted provider can access the same whitelisted directories.
 *
 * @author kongweiguang
 */
public final class LocalSandboxProvider implements SandboxProvider {
    private final LocalPathPolicy basePathPolicy;
    private final SandboxPolicy policy;
    private final String policyFingerprint;

    private LocalSandboxProvider(LocalPathPolicy basePathPolicy, SandboxPolicy policy) {
        this.basePathPolicy = Objects.requireNonNull(basePathPolicy, "basePathPolicy");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.policyFingerprint = sha256Hex(basePathPolicy.fingerprint() + "|" + policy.fingerprint());
    }

    /** Creates a sandboxed provider with default {@link SandboxPolicy} (commands disabled). */
    public static LocalSandboxProvider sandboxed(Path rootDir) {
        return sandboxed(rootDir, SandboxPolicy.defaults());
    }

    /** Creates a sandboxed provider isolating each {@link SessionKey} under {@code rootDir}. */
    public static LocalSandboxProvider sandboxed(Path rootDir, SandboxPolicy policy) {
        return new LocalSandboxProvider(LocalPathPolicy.sandboxed(rootDir), policy);
    }

    /** Creates a rooted multi-whitelist provider with default {@link SandboxPolicy}. */
    public static LocalSandboxProvider rooted(List<Path> allowedRoots) {
        return rooted(allowedRoots, SandboxPolicy.defaults());
    }

    /** Creates a rooted multi-whitelist provider enforcing {@code policy}. */
    public static LocalSandboxProvider rooted(List<Path> allowedRoots, SandboxPolicy policy) {
        return new LocalSandboxProvider(LocalPathPolicy.rooted(allowedRoots), policy);
    }

    /** Returns the active workspace policy. */
    @Override
    public SandboxPolicy policy() {
        return policy;
    }

    /** Returns the base path policy governing root confinement. */
    public LocalPathPolicy pathPolicy() {
        return basePathPolicy;
    }

    /** Acquires a confined {@link Sandbox} handle for {@code context.sessionKey()}. */
    @Override
    public Sandbox acquire(ToolCallContext context, CancellationToken cancellation) {
        Objects.requireNonNull(context, "context");
        CancellationToken paramToken = cancellation == null ? CancellationToken.none() : cancellation;
        context.cancellation().throwIfCancelled();
        paramToken.throwIfCancelled();

        String partition = partitionKey(context.sessionKey());
        LocalPathPolicy workspacePathPolicy;
        String workspaceId;
        if (basePathPolicy.mode() == LocalPathPolicy.Mode.SANDBOXED) {
            ensureDirectory(basePathPolicy.primaryRoot());
            Path sessionRoot = basePathPolicy.resolve(partition);
            if (Files.isSymbolicLink(sessionRoot)) {
                throw SandboxException.accessDenied(
                        "Session workspace directory cannot be a symbolic link");
            }
            ensureDirectory(sessionRoot);
            verifySessionPartitionCanonical(basePathPolicy.primaryRoot(), sessionRoot, partition);
            workspacePathPolicy = LocalPathPolicy.sandboxed(sessionRoot);
            workspaceId = "local-sandbox-" + partition;
        } else {
            workspacePathPolicy = basePathPolicy;
            workspaceId = "local-rooted-" + partition;
        }

        LocalSandboxFiles files = new LocalSandboxFiles(workspacePathPolicy, policy);
        LocalCommandExecutor commands = policy.allowCommands()
                ? new LocalCommandExecutor(workspacePathPolicy, policy)
                : null;
        return new LocalSandbox(workspaceId, files, commands);
    }

    /** Returns a context-specific digest combining provider policy and hashed session partition. */
    @Override
    public String environmentFingerprint(ToolCallContext context) {
        Objects.requireNonNull(context, "context");
        return sha256Hex(policyFingerprint + "|" + partitionKey(context.sessionKey()));
    }

    /** Returns a static digest covering mode, allowed roots, and every {@link SandboxPolicy} field. */
    @Override
    public String policyFingerprint() {
        return policyFingerprint;
    }

    /**
     * Hashes {@code (tenantId, userId, sessionId)} with length prefixes so delimiter characters
     * or path traversal payloads inside raw identifiers can never collide or escape.
     */
    static String partitionKey(SessionKey sessionKey) {
        Objects.requireNonNull(sessionKey, "sessionKey");
        String canonical = sessionKey.tenantId().length() + ":" + sessionKey.tenantId()
                + "|" + sessionKey.userId().length() + ":" + sessionKey.userId()
                + "|" + sessionKey.sessionId().length() + ":" + sessionKey.sessionId();
        return sha256Hex(canonical);
    }

    /**
     * Verifies the realized session root equals {@code primaryRoot/<partition>} exactly so an
     * in-root symlink or NTFS junction cannot redirect one session into another's directory.
     */
    static void verifySessionPartitionCanonical(Path primaryRoot, Path sessionRoot, String partition) {
        try {
            Path expected = primaryRoot.toRealPath().resolve(partition);
            Path actual = sessionRoot.toRealPath();
            if (!actual.equals(expected)) {
                throw SandboxException.accessDenied(
                        "Session workspace directory resolves outside its assigned partition");
            }
        } catch (IOException error) {
            throw SandboxException.accessDenied(
                    "Failed to verify canonical session workspace directory");
        }
    }

    /** Creates missing workspace directories, translating I/O failures into {@link SandboxException}. */
    private static void ensureDirectory(Path dir) {
        try {
            Files.createDirectories(dir);
        } catch (IOException error) {
            throw SandboxException.ioFailure("Failed to initialize workspace directory", error);
        }
    }

    /**
     * Computes lowercase hexadecimal SHA-256 over strictly encoded UTF-8 bytes so unpaired
     * UTF-16 surrogates fail fast instead of silently mapping to {@code U+FFFD}.
     */
    private static String sha256Hex(String value) {
        try {
            CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT);
            ByteBuffer encoded = encoder.encode(CharBuffer.wrap(value));
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(encoded);
            return HexFormat.of().formatHex(digest.digest());
        } catch (CharacterCodingException error) {
            throw new IllegalArgumentException("Input contains invalid UTF-16 sequence", error);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", error);
        }
    }
}
