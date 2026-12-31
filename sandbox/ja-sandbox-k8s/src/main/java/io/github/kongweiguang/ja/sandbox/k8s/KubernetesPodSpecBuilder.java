/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.sandbox.k8s;

import io.fabric8.kubernetes.api.model.Capabilities;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.EmptyDirVolumeSource;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodSecurityContext;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.api.model.SeccompProfile;
import io.fabric8.kubernetes.api.model.SecurityContext;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.github.kongweiguang.ja.sandbox.backend.SandboxCreateRequest;
import io.github.kongweiguang.ja.sandbox.backend.SandboxSessionIdentity;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Pure builder producing hardened Kubernetes {@link Pod} manifests for tenant sandbox execution.
 *
 * <p>Reserved {@code ja.*} labels are always written after {@code extraLabels} so callers cannot
 * spoof namespace or ownership metadata, and security fields ({@code runAsNonRoot=true},
 * {@code allowPrivilegeEscalation=false}, {@code capabilities.drop=["ALL"]},
 * {@code seccompProfile=RuntimeDefault}) are unconditionally enforced.
 *
 * @author kongweiguang
 */
public final class KubernetesPodSpecBuilder {
    public static final String CONTAINER_NAME = "sandbox";
    public static final String WORKSPACE_VOLUME_NAME = "workspace";
    public static final String TMP_VOLUME_NAME = "tmp";
    public static final String KEEP_ALIVE_SCRIPT = "trap 'exit 0' TERM INT; while :; do sleep 3600; done";

    private static final int MAX_POD_NAME_LENGTH = 63;
    private static final int MAX_LABEL_VALUE_LENGTH = 63;
    private static final int SESSION_HASH_NAME_PREFIX = 16;

    private KubernetesPodSpecBuilder() {
    }

    /** Builds a hardened Pod manifest scoped to {@code request} and {@code ownerId}. */
    public static Pod build(
            KubernetesSandboxOptions options,
            String ownerId,
            SandboxCreateRequest request,
            String uniqueSuffix) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(ownerId, "ownerId");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(uniqueSuffix, "uniqueSuffix");

        String sessionHash = SandboxSessionIdentity.sessionHash(request.sessionKey());
        String podName = buildPodName(options.podPrefix(), ownerId, sessionHash, uniqueSuffix);

        Map<String, String> labels = new LinkedHashMap<>(options.extraLabels());
        labels.put("ja.managed", "true");
        labels.put("ja.namespace", truncateLabelValue(options.jaNamespace()));
        labels.put("ja.owner", truncateLabelValue(ownerId));
        labels.put("ja.workspace", truncateLabelValue(request.workspaceId()));
        labels.put("ja.session.hash", sessionHash.substring(0, MAX_LABEL_VALUE_LENGTH));

        ObjectMeta metadata = new ObjectMeta();
        metadata.setName(podName);
        metadata.setNamespace(options.namespace());
        metadata.setLabels(labels);

        PodSpec spec = new PodSpec();
        spec.setRestartPolicy("Never");
        spec.setActiveDeadlineSeconds(options.activeDeadlineSeconds());
        spec.setAutomountServiceAccountToken(options.automountServiceAccountToken());
        if (options.serviceAccountName() != null) {
            spec.setServiceAccountName(options.serviceAccountName());
        }
        spec.setSecurityContext(buildPodSecurityContext(options));
        spec.setVolumes(List.of(
                emptyDirVolume(WORKSPACE_VOLUME_NAME),
                emptyDirVolume(TMP_VOLUME_NAME)));
        spec.setContainers(List.of(buildContainer(options)));

        Pod pod = new Pod();
        pod.setApiVersion("v1");
        pod.setKind("Pod");
        pod.setMetadata(metadata);
        pod.setSpec(spec);
        return pod;
    }

    /**
     * Generates a DNS-1123-compliant Pod name bounded to 63 characters using only lowercase
     * alphanumeric characters and hyphens.
     */
    static String buildPodName(
            String prefix, String ownerId, String sessionHash, String uniqueSuffix) {
        String safeSuffix = sanitizeDnsSegment(uniqueSuffix);
        String safeHash = sessionHash.substring(0, SESSION_HASH_NAME_PREFIX);
        String tail = "-" + safeHash + "-" + safeSuffix;
        String safePrefix = sanitizeDnsSegment(prefix);
        String safeOwner = sanitizeDnsSegment(ownerId);
        String head = safePrefix + "-" + safeOwner;
        String raw = head + tail;
        if (raw.length() <= MAX_POD_NAME_LENGTH) {
            return raw;
        }
        int maxHead = MAX_POD_NAME_LENGTH - tail.length();
        if (maxHead <= 0) {
            String compact = (safeHash + "-" + safeSuffix);
            return compact.length() <= MAX_POD_NAME_LENGTH
                    ? compact
                    : safeSuffix.substring(0, Math.min(safeSuffix.length(), MAX_POD_NAME_LENGTH));
        }
        String trimmedHead = head.substring(0, maxHead);
        while (trimmedHead.endsWith("-")) {
            trimmedHead = trimmedHead.substring(0, trimmedHead.length() - 1);
        }
        return trimmedHead.isEmpty() ? tail.substring(1) : trimmedHead + tail;
    }

    private static PodSecurityContext buildPodSecurityContext(KubernetesSandboxOptions options) {
        PodSecurityContext context = new PodSecurityContext();
        context.setRunAsNonRoot(Boolean.TRUE);
        context.setRunAsUser(options.runAsUser());
        context.setRunAsGroup(options.runAsGroup());
        context.setFsGroup(options.runAsGroup());
        context.setSeccompProfile(runtimeDefaultSeccomp());
        return context;
    }

    private static Container buildContainer(KubernetesSandboxOptions options) {
        Container container = new Container();
        container.setName(CONTAINER_NAME);
        container.setImage(options.image());
        container.setImagePullPolicy(options.imagePullPolicy());
        container.setWorkingDir(options.workspaceRoot());
        container.setCommand(List.of("sh", "-c", KEEP_ALIVE_SCRIPT));
        container.setSecurityContext(buildContainerSecurityContext(options));
        container.setResources(buildResources(options));
        container.setVolumeMounts(List.of(
                volumeMount(WORKSPACE_VOLUME_NAME, options.workspaceRoot()),
                volumeMount(TMP_VOLUME_NAME, "/tmp")));

        if (!options.env().isEmpty()) {
            List<EnvVar> envVars = new ArrayList<>(options.env().size());
            for (Map.Entry<String, String> entry : options.env().entrySet()) {
                EnvVar envVar = new EnvVar();
                envVar.setName(entry.getKey());
                envVar.setValue(entry.getValue());
                envVars.add(envVar);
            }
            container.setEnv(envVars);
        }
        return container;
    }

    private static SecurityContext buildContainerSecurityContext(KubernetesSandboxOptions options) {
        Capabilities capabilities = new Capabilities();
        capabilities.setDrop(List.of("ALL"));

        SecurityContext context = new SecurityContext();
        context.setAllowPrivilegeEscalation(Boolean.FALSE);
        context.setRunAsNonRoot(Boolean.TRUE);
        context.setRunAsUser(options.runAsUser());
        context.setRunAsGroup(options.runAsGroup());
        context.setReadOnlyRootFilesystem(options.readOnlyRootFilesystem());
        context.setCapabilities(capabilities);
        context.setSeccompProfile(runtimeDefaultSeccomp());
        return context;
    }

    private static SeccompProfile runtimeDefaultSeccomp() {
        SeccompProfile profile = new SeccompProfile();
        profile.setType("RuntimeDefault");
        return profile;
    }

    private static ResourceRequirements buildResources(KubernetesSandboxOptions options) {
        ResourceRequirements resources = new ResourceRequirements();
        Map<String, Quantity> limits = new LinkedHashMap<>();
        limits.put("cpu", new Quantity(options.cpuLimit()));
        limits.put("memory", new Quantity(options.memoryLimit()));
        resources.setLimits(limits);

        Map<String, Quantity> requests = new LinkedHashMap<>();
        requests.put("cpu", new Quantity(options.cpuRequest()));
        requests.put("memory", new Quantity(options.memoryRequest()));
        resources.setRequests(requests);
        return resources;
    }

    private static final String DEFAULT_EMPTY_DIR_SIZE_LIMIT = "512Mi";

    private static Volume emptyDirVolume(String name) {
        Volume volume = new Volume();
        volume.setName(name);
        EmptyDirVolumeSource source = new EmptyDirVolumeSource();
        source.setSizeLimit(new Quantity(DEFAULT_EMPTY_DIR_SIZE_LIMIT));
        volume.setEmptyDir(source);
        return volume;
    }

    private static VolumeMount volumeMount(String name, String mountPath) {
        VolumeMount mount = new VolumeMount();
        mount.setName(name);
        mount.setMountPath(mountPath);
        return mount;
    }

    private static String sanitizeDnsSegment(String raw) {
        String lower = raw.toLowerCase(Locale.ROOT);
        StringBuilder out = new StringBuilder(lower.length());
        boolean lastHyphen = true;
        for (int i = 0; i < lower.length(); i++) {
            char ch = lower.charAt(i);
            if ((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
                out.append(ch);
                lastHyphen = false;
            } else if (!lastHyphen) {
                out.append('-');
                lastHyphen = true;
            }
        }
        while (!out.isEmpty() && out.charAt(out.length() - 1) == '-') {
            out.deleteCharAt(out.length() - 1);
        }
        return out.isEmpty() ? "x" : out.toString();
    }

    private static String truncateLabelValue(String value) {
        String normalized = value.length() > MAX_LABEL_VALUE_LENGTH
                ? SandboxSessionIdentity.sha256Hex(value).substring(0, MAX_LABEL_VALUE_LENGTH)
                : value;
        while (normalized.endsWith("-") || normalized.endsWith("_") || normalized.endsWith(".")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized.isEmpty() ? "x" : normalized;
    }
}
