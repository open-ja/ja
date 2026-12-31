/* SPDX-License-Identifier: Apache-2.0 */
/**
 * Shared write-ahead log (WAL) persistence SPI and single-implementation state-machine store.
 *
 * <p>Backends implement {@link io.github.kongweiguang.ja.agent.store.wal.SessionWalRepository} and
 * delegate all 42 {@link io.github.kongweiguang.ja.agent.store.AgentStore} methods to
 * {@link io.github.kongweiguang.ja.agent.store.wal.StateMachineAgentStore} so concurrency,
 * fencing, idempotency, retention, and summary invariants stay defined in one place.
 *
 * @author kongweiguang
 */
package io.github.kongweiguang.ja.agent.store.wal;
