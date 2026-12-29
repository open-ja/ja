/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.agent.sandbox.k8s;

import io.github.kongweiguang.ja.agent.workspace.WorkspacePolicy;
import io.github.kongweiguang.ja.agent.workspace.sandbox.SandboxSessionIdentity;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Immutable configuration governing Kubernetes sandbox Pod creation, hardening, and workspace policy.
 *
 * <p>Enforces non-root execution ({@code runAsUser > 0}), {@code allowPrivilegeEscalation=false}
 * (non-configurable), disabled service-account token automounting by default, bounded resource
 * limits, and a finite {@code activeDeadlineSeconds} so abandoned Pods cannot run indefinitely.
 *
 * @author kongweiguang
 */
public final class KubernetesSandboxOptions {
    public static final String DEFAULT_NAMESPACE = "default";
    public static final String DEFAULT_JA_NAMESPACE = "default";
    public static final String DEFAULT_WORKSPACE_ROOT = "/workspace";
    public static final String DEFAULT_CPU_LIMIT = "1";
    public static final String DEFAULT_MEMORY_LIMIT = "512Mi";
    public static final String DEFAULT_CPU_REQUEST = "100m";
    public static final String DEFAULT_MEMORY_REQUEST = "128Mi";
    public static final long DEFAULT_RUN_AS_USER = 1000L;
    public static final long DEFAULT_RUN_AS_GROUP = 1000L;
    public static final boolean DEFAULT_READ_ONLY_ROOT_FILESYSTEM = true;
    public static final long DEFAULT_ACTIVE_DEADLINE_SECONDS = 3600L;
    public static final Duration DEFAULT_STARTUP_TIMEOUT = Duration.ofSeconds(60L);
    public static final long DEFAULT_GRACE_PERIOD_SECONDS = 5L;
    public static final String DEFAULT_IMAGE_PULL_POLICY = "IfNotPresent";
    public static final String DEFAULT_POD_PREFIX = "ja-sandbox";

    private static final Pattern DNS_LABEL_PATTERN = Pattern.compile("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$");
    private static final Pattern POD_PREFIX_PATTERN = Pattern.compile("^[a-z0-9]([-a-z0-9]{0,20}[a-z0-9])?$");
    private static final Pattern JA_NAMESPACE_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$");
    private static final Pattern LABEL_KEY_PATTERN =
            Pattern.compile("^([a-z0-9]([-a-z0-9.]*[a-z0-9])?/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$");
    private static final Pattern LABEL_VALUE_PATTERN =
            Pattern.compile("^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$");
    private static final Pattern ENV_KEY_PATTERN = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
    private static final Set<String> ALLOWED_PULL_POLICIES = Set.of("Always", "IfNotPresent", "Never");

    private final String namespace;
    private final String jaNamespace;
    private final String image;
    private final String serviceAccountName;
    private final boolean automountServiceAccountToken;
    private final String workspaceRoot;
    private final String cpuLimit;
    private final String memoryLimit;
    private final String cpuRequest;
    private final String memoryRequest;
    private final long runAsUser;
    private final long runAsGroup;
    private final boolean readOnlyRootFilesystem;
    private final long activeDeadlineSeconds;
    private final Duration startupTimeout;
    private final long gracePeriodSeconds;
    private final String imagePullPolicy;
    private final String podPrefix;
    private final Map<String, String> extraLabels;
    private final Map<String, String> env;
    private final WorkspacePolicy policy;
    private final String digest;

    private KubernetesSandboxOptions(Builder builder) {
        this.namespace = requirePattern(builder.namespace, DNS_LABEL_PATTERN, "namespace");
        this.jaNamespace = requirePattern(builder.jaNamespace, JA_NAMESPACE_PATTERN, "jaNamespace");
        this.image = requireSafeToken(builder.image, "image");
        this.serviceAccountName = builder.serviceAccountName == null || builder.serviceAccountName.isBlank()
                ? null
                : requirePattern(builder.serviceAccountName, DNS_LABEL_PATTERN, "serviceAccountName");
        this.automountServiceAccountToken = builder.automountServiceAccountToken;
        this.workspaceRoot = validateWorkspaceRoot(builder.workspaceRoot);
        this.cpuLimit = requireSafeToken(builder.cpuLimit, "cpuLimit");
        this.memoryLimit = requireSafeToken(builder.memoryLimit, "memoryLimit");
        this.cpuRequest = requireSafeToken(builder.cpuRequest, "cpuRequest");
        this.memoryRequest = requireSafeToken(builder.memoryRequest, "memoryRequest");
        if (builder.runAsUser <= 0L) {
            throw new IllegalArgumentException("runAsUser must be greater than zero to enforce non-root execution");
        }
        if (builder.runAsGroup <= 0L) {
            throw new IllegalArgumentException("runAsGroup must be greater than zero");
        }
        this.runAsUser = builder.runAsUser;
        this.runAsGroup = builder.runAsGroup;
        this.readOnlyRootFilesystem = builder.readOnlyRootFilesystem;
        if (builder.activeDeadlineSeconds <= 0L) {
            throw new IllegalArgumentException("activeDeadlineSeconds must be positive");
        }
        this.activeDeadlineSeconds = builder.activeDeadlineSeconds;
        Objects.requireNonNull(builder.startupTimeout, "startupTimeout");
        if (builder.startupTimeout.isZero() || builder.startupTimeout.isNegative()) {
            throw new IllegalArgumentException("startupTimeout must be positive");
        }
        this.startupTimeout = builder.startupTimeout;
        if (builder.gracePeriodSeconds < 0L) {
            throw new IllegalArgumentException("gracePeriodSeconds cannot be negative");
        }
        this.gracePeriodSeconds = builder.gracePeriodSeconds;
        Objects.requireNonNull(builder.imagePullPolicy, "imagePullPolicy");
        if (!ALLOWED_PULL_POLICIES.contains(builder.imagePullPolicy)) {
            throw new IllegalArgumentException(
                    "imagePullPolicy must be one of " + ALLOWED_PULL_POLICIES + ": " + builder.imagePullPolicy);
        }
        this.imagePullPolicy = builder.imagePullPolicy;
        this.podPrefix = requirePattern(builder.podPrefix, POD_PREFIX_PATTERN, "podPrefix");
        this.extraLabels = freezeLabels(builder.extraLabels);
        this.env = freezeEnv(builder.env);
        this.policy = Objects.requireNonNull(builder.policy, "policy");
        this.digest = computeDigest();
    }

    /** Creates a builder initialized with hardened defaults for {@code image}. */
    public static Builder builder(String image) {
        return new Builder(image);
    }

    /** Returns a builder pre-populated with every field of this immutable options snapshot. */
    public Builder toBuilder() {
        return new Builder(image)
                .namespace(namespace)
                .jaNamespace(jaNamespace)
                .serviceAccountName(serviceAccountName)
                .automountServiceAccountToken(automountServiceAccountToken)
                .workspaceRoot(workspaceRoot)
                .cpuLimit(cpuLimit)
                .memoryLimit(memoryLimit)
                .cpuRequest(cpuRequest)
                .memoryRequest(memoryRequest)
                .runAsUser(runAsUser)
                .runAsGroup(runAsGroup)
                .readOnlyRootFilesystem(readOnlyRootFilesystem)
                .activeDeadlineSeconds(activeDeadlineSeconds)
                .startupTimeout(startupTimeout)
                .gracePeriodSeconds(gracePeriodSeconds)
                .imagePullPolicy(imagePullPolicy)
                .podPrefix(podPrefix)
                .extraLabels(extraLabels)
                .env(env)
                .policy(policy);
    }

    /** Returns the Kubernetes namespace where sandbox Pods are created. */
    public String namespace() {
        return namespace;
    }

    /** Returns the logical Ja namespace stamped into the {@code ja.namespace} Pod label. */
    public String jaNamespace() {
        return jaNamespace;
    }

    /** Returns the container image reference run inside each sandbox Pod. */
    public String image() {
        return image;
    }

    /** Returns the optional Kubernetes ServiceAccount name, or {@code null} for namespace default. */
    public String serviceAccountName() {
        return serviceAccountName;
    }

    /** Returns whether the ServiceAccount token is automounted (defaults to {@code false}). */
    public boolean automountServiceAccountToken() {
        return automountServiceAccountToken;
    }

    /** Returns the normalized absolute POSIX workspace root mounted inside the container. */
    public String workspaceRoot() {
        return workspaceRoot;
    }

    /** Returns the container CPU resource limit quantity. */
    public String cpuLimit() {
        return cpuLimit;
    }

    /** Returns the container memory resource limit quantity. */
    public String memoryLimit() {
        return memoryLimit;
    }

    /** Returns the container CPU resource request quantity. */
    public String cpuRequest() {
        return cpuRequest;
    }

    /** Returns the container memory resource request quantity. */
    public String memoryRequest() {
        return memoryRequest;
    }

    /** Returns the enforced non-root UID used inside sandbox Pods. */
    public long runAsUser() {
        return runAsUser;
    }

    /** Returns the enforced non-root GID and {@code fsGroup} used inside sandbox Pods. */
    public long runAsGroup() {
        return runAsGroup;
    }

    /** Returns whether the container root filesystem is mounted read-only (defaults to {@code true}). */
    public boolean readOnlyRootFilesystem() {
        return readOnlyRootFilesystem;
    }

    /** Always returns {@code false}; privilege escalation cannot be enabled on sandbox Pods. */
    public boolean allowPrivilegeEscalation() {
        return false;
    }

    /** Returns the Pod {@code activeDeadlineSeconds} hard execution cap. */
    public long activeDeadlineSeconds() {
        return activeDeadlineSeconds;
    }

    /** Returns the maximum wait duration for a newly created Pod to reach Ready state. */
    public Duration startupTimeout() {
        return startupTimeout;
    }

    /** Returns the grace period in seconds applied when deleting sandbox Pods. */
    public long gracePeriodSeconds() {
        return gracePeriodSeconds;
    }

    /** Returns the container {@code imagePullPolicy}. */
    public String imagePullPolicy() {
        return imagePullPolicy;
    }

    /** Returns the validated DNS-1123 prefix prepended to generated Pod names. */
    public String podPrefix() {
        return podPrefix;
    }

    /** Returns an immutable sorted copy of caller-supplied extra Pod labels. */
    public Map<String, String> extraLabels() {
        return Map.copyOf(extraLabels);
    }

    /** Returns an immutable sorted copy of environment variables injected into the Pod. */
    public Map<String, String> env() {
        return Map.copyOf(env);
    }

    /** Returns the effective {@link WorkspacePolicy} enforced on files and commands. */
    public WorkspacePolicy policy() {
        return policy;
    }

    /** Returns a deterministic SHA-256 hex digest covering every option and policy field. */
    public String digest() {
        return digest;
    }

    private String computeDigest() {
        StringBuilder canonical = new StringBuilder("k8s-v1");
        appendField(canonical, "ns", namespace);
        appendField(canonical, "jans", jaNamespace);
        appendField(canonical, "img", image);
        appendField(canonical, "sa", serviceAccountName == null ? "" : serviceAccountName);
        appendField(canonical, "automount", Boolean.toString(automountServiceAccountToken));
        appendField(canonical, "ws", workspaceRoot);
        appendField(canonical, "cpuL", cpuLimit);
        appendField(canonical, "memL", memoryLimit);
        appendField(canonical, "cpuR", cpuRequest);
        appendField(canonical, "memR", memoryRequest);
        appendField(canonical, "uid", Long.toString(runAsUser));
        appendField(canonical, "gid", Long.toString(runAsGroup));
        appendField(canonical, "ro", Boolean.toString(readOnlyRootFilesystem));
        appendField(canonical, "priv", "false");
        appendField(canonical, "deadline", Long.toString(activeDeadlineSeconds));
        appendField(canonical, "startup", startupTimeout.toSeconds() + "." + startupTimeout.getNano());
        appendField(canonical, "grace", Long.toString(gracePeriodSeconds));
        appendField(canonical, "pull", imagePullPolicy);
        appendField(canonical, "prefix", podPrefix);
        for (Map.Entry<String, String> entry : extraLabels.entrySet()) {
            appendField(canonical, "lk", entry.getKey());
            appendField(canonical, "lv", entry.getValue());
        }
        for (Map.Entry<String, String> entry : env.entrySet()) {
            appendField(canonical, "ek", entry.getKey());
            appendField(canonical, "ev", entry.getValue());
        }
        appendField(canonical, "pol", policy.fingerprint());
        return SandboxSessionIdentity.sha256Hex(canonical.toString());
    }

    private static void appendField(StringBuilder out, String key, String value) {
        out.append('|').append(key).append('=').append(value.length()).append(':').append(value);
    }

    static String requireSafeToken(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName);
        if (value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " cannot be blank");
        }
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " cannot contain NUL byte");
        }
        if (!value.equals(value.trim())) {
            throw new IllegalArgumentException(fieldName + " cannot have leading or trailing whitespace");
        }
        if (value.startsWith("-")) {
            throw new IllegalArgumentException(fieldName + " cannot start with '-'");
        }
        return value;
    }

    private static String requirePattern(String value, Pattern pattern, String fieldName) {
        String checked = requireSafeToken(value, fieldName);
        if (!pattern.matcher(checked).matches()) {
            throw new IllegalArgumentException(fieldName + " must match " + pattern.pattern() + ": " + checked);
        }
        return checked;
    }

    private static String validateWorkspaceRoot(String value) {
        String checked = requireSafeToken(value, "workspaceRoot");
        if (checked.indexOf('\\') >= 0 || checked.indexOf(':') >= 0) {
            throw new IllegalArgumentException("workspaceRoot cannot contain '\\\\' or ':'");
        }
        if (!checked.startsWith("/")) {
            throw new IllegalArgumentException("workspaceRoot must be an absolute POSIX path");
        }
        String normalized = checked;
        while (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        if ("/".equals(normalized)) {
            throw new IllegalArgumentException("workspaceRoot cannot be '/'");
        }
        String[] parts = normalized.split("/", -1);
        for (int i = 1; i < parts.length; i++) {
            String segment = parts[i];
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new IllegalArgumentException("workspaceRoot must be normalized without '.', '..', or empty segments");
            }
        }
        return normalized;
    }

    private static Map<String, String> freezeLabels(Map<String, String> raw) {
        Objects.requireNonNull(raw, "extraLabels");
        if (raw.isEmpty()) {
            return Map.of();
        }
        Map<String, String> sorted = new TreeMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            String key = requirePattern(entry.getKey(), LABEL_KEY_PATTERN, "extraLabels key");
            String val = Objects.requireNonNull(entry.getValue(), "extraLabels value for " + key);
            if (val.length() > 63 || !LABEL_VALUE_PATTERN.matcher(val).matches()) {
                throw new IllegalArgumentException("Invalid Kubernetes label value for key " + key);
            }
            sorted.put(key, val);
        }
        return Collections.unmodifiableMap(sorted);
    }

    private static Map<String, String> freezeEnv(Map<String, String> raw) {
        Objects.requireNonNull(raw, "env");
        if (raw.isEmpty()) {
            return Map.of();
        }
        Map<String, String> sorted = new TreeMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey(), "env key");
            String val = Objects.requireNonNull(entry.getValue(), "env value for key " + key);
            if (!ENV_KEY_PATTERN.matcher(key).matches()) {
                throw new IllegalArgumentException("Invalid environment variable name: " + key);
            }
            if (val.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("Environment variable value cannot contain NUL byte: " + key);
            }
            sorted.put(key, val);
        }
        return Collections.unmodifiableMap(sorted);
    }

    /** Summarizes options without printing environment variable values that may carry secrets. */
    @Override
    public String toString() {
        return "KubernetesSandboxOptions[namespace=" + namespace
                + ", jaNamespace=" + jaNamespace
                + ", image=" + image
                + ", workspaceRoot=" + workspaceRoot
                + ", cpuLimit=" + cpuLimit
                + ", memoryLimit=" + memoryLimit
                + ", runAsUser=" + runAsUser
                + ", runAsGroup=" + runAsGroup
                + ", readOnlyRootFilesystem=" + readOnlyRootFilesystem
                + ", allowPrivilegeEscalation=false"
                + ", activeDeadlineSeconds=" + activeDeadlineSeconds
                + ", envKeys=" + env.keySet() + "]";
    }

    /**
     * Mutable builder for {@link KubernetesSandboxOptions}.
     *
     * @author kongweiguang
     */
    public static final class Builder {
        private String namespace = DEFAULT_NAMESPACE;
        private String jaNamespace = DEFAULT_JA_NAMESPACE;
        private String image;
        private String serviceAccountName;
        private boolean automountServiceAccountToken;
        private String workspaceRoot = DEFAULT_WORKSPACE_ROOT;
        private String cpuLimit = DEFAULT_CPU_LIMIT;
        private String memoryLimit = DEFAULT_MEMORY_LIMIT;
        private String cpuRequest = DEFAULT_CPU_REQUEST;
        private String memoryRequest = DEFAULT_MEMORY_REQUEST;
        private long runAsUser = DEFAULT_RUN_AS_USER;
        private long runAsGroup = DEFAULT_RUN_AS_GROUP;
        private boolean readOnlyRootFilesystem = DEFAULT_READ_ONLY_ROOT_FILESYSTEM;
        private long activeDeadlineSeconds = DEFAULT_ACTIVE_DEADLINE_SECONDS;
        private Duration startupTimeout = DEFAULT_STARTUP_TIMEOUT;
        private long gracePeriodSeconds = DEFAULT_GRACE_PERIOD_SECONDS;
        private String imagePullPolicy = DEFAULT_IMAGE_PULL_POLICY;
        private String podPrefix = DEFAULT_POD_PREFIX;
        private Map<String, String> extraLabels = new LinkedHashMap<>();
        private Map<String, String> env = new LinkedHashMap<>();
        private WorkspacePolicy policy = WorkspacePolicy.builder().allowCommands(true).build();

        private Builder(String image) {
            this.image = image;
        }

        /** Sets the Kubernetes namespace for sandbox Pods. */
        public Builder namespace(String value) {
            this.namespace = value;
            return this;
        }

        /** Sets the logical Ja namespace written to {@code ja.namespace}. */
        public Builder jaNamespace(String value) {
            this.jaNamespace = value;
            return this;
        }

        /** Sets the container image reference. */
        public Builder image(String value) {
            this.image = value;
            return this;
        }

        /** Sets an optional Kubernetes ServiceAccount name. */
        public Builder serviceAccountName(String value) {
            this.serviceAccountName = value;
            return this;
        }

        /** Controls ServiceAccount token automounting (defaults to {@code false}). */
        public Builder automountServiceAccountToken(boolean value) {
            this.automountServiceAccountToken = value;
            return this;
        }

        /** Sets the absolute POSIX workspace root directory mounted inside the Pod. */
        public Builder workspaceRoot(String value) {
            this.workspaceRoot = value;
            return this;
        }

        /** Sets the container CPU limit quantity (for example {@code "1"} or {@code "500m"}). */
        public Builder cpuLimit(String value) {
            this.cpuLimit = value;
            return this;
        }

        /** Sets the container memory limit quantity (for example {@code "512Mi"}). */
        public Builder memoryLimit(String value) {
            this.memoryLimit = value;
            return this;
        }

        /** Sets the container CPU request quantity. */
        public Builder cpuRequest(String value) {
            this.cpuRequest = value;
            return this;
        }

        /** Sets the container memory request quantity. */
        public Builder memoryRequest(String value) {
            this.memoryRequest = value;
            return this;
        }

        /** Sets the non-root UID (must be {@code > 0}). */
        public Builder runAsUser(long value) {
            this.runAsUser = value;
            return this;
        }

        /** Sets the non-root GID and {@code fsGroup} (must be {@code > 0}). */
        public Builder runAsGroup(long value) {
            this.runAsGroup = value;
            return this;
        }

        /** Controls whether the container root filesystem is mounted read-only. */
        public Builder readOnlyRootFilesystem(boolean value) {
            this.readOnlyRootFilesystem = value;
            return this;
        }

        /** Sets the Pod {@code activeDeadlineSeconds} hard lifetime cap. */
        public Builder activeDeadlineSeconds(long value) {
            this.activeDeadlineSeconds = value;
            return this;
        }

        /** Sets the maximum duration spent waiting for a created Pod to become Ready. */
        public Builder startupTimeout(Duration value) {
            this.startupTimeout = value;
            return this;
        }

        /** Sets the grace period in seconds used when deleting sandbox Pods. */
        public Builder gracePeriodSeconds(long value) {
            this.gracePeriodSeconds = value;
            return this;
        }

        /** Sets the container {@code imagePullPolicy} ({@code Always}, {@code IfNotPresent}, {@code Never}). */
        public Builder imagePullPolicy(String value) {
            this.imagePullPolicy = value;
            return this;
        }

        /** Sets the DNS-1123 prefix prepended to generated Pod names. */
        public Builder podPrefix(String value) {
            this.podPrefix = value;
            return this;
        }

        /** Replaces extra labels attached to created Pods (reserved {@code ja.*} labels always win). */
        public Builder extraLabels(Map<String, String> value) {
            Objects.requireNonNull(value, "extraLabels");
            this.extraLabels = new LinkedHashMap<>(value);
            return this;
        }

        /** Replaces environment variables injected into the sandbox container. */
        public Builder env(Map<String, String> value) {
            Objects.requireNonNull(value, "env");
            this.env = new LinkedHashMap<>(value);
            return this;
        }

        /** Adds or overwrites one environment variable injected into the sandbox container. */
        public Builder putEnv(String key, String value) {
            this.env.put(key, value);
            return this;
        }

        /** Sets the {@link WorkspacePolicy} enforced on files and commands. */
        public Builder policy(WorkspacePolicy value) {
            this.policy = value;
            return this;
        }

        /** Validates and creates an immutable {@link KubernetesSandboxOptions} snapshot. */
        public KubernetesSandboxOptions build() {
            return new KubernetesSandboxOptions(this);
        }
    }
}
