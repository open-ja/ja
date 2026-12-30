/* SPDX-License-Identifier: Apache-2.0 */
/**
 * OpenAI Chat Completions wire protocol adapter ({@code openai-chat}).
 *
 * <p>Provides inbound request parsing/conversion with fail-closed SSRF media validation and
 * outbound streaming/non-streaming encoding compatible with OpenAI Chat Completions clients and
 * {@code ja-ai}'s {@code OpenAiCompletionsProvider}.
 *
 * @author kongweiguang
 */
package io.github.kongweiguang.ja.protocol.openai;
