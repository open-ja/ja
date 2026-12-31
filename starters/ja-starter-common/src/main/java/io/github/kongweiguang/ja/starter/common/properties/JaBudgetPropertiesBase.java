/* SPDX-License-Identifier: Apache-2.0 */
package io.github.kongweiguang.ja.starter.common.properties;

import io.github.kongweiguang.ja.agent.governance.CostPolicy;
import io.github.kongweiguang.ja.agent.governance.MoneyAmount;
import io.github.kongweiguang.ja.agent.governance.RunBudget;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

/**
 * Default cumulative run budget ceilings enforced across model calls, tools, tokens, time, and cost.
 *
 * @author kongweiguang
 */
public class JaBudgetPropertiesBase {
    private Integer maxModelCalls;
    private Integer maxToolCalls;
    private Long maxInputTokens;
    private Long maxOutputTokens;
    private Long maxTotalTokens;
    private Duration maxActiveDuration;
    private Instant deadline;
    private BigDecimal maxCostAmount;
    private String maxCostCurrency;
    private CostPolicy costPolicy = CostPolicy.TRACK_IF_AVAILABLE;

    /** Builds an immutable {@link RunBudget}, pairing cost amount and currency explicitly. */
    public RunBudget toRunBudget() {
        MoneyAmount maxCost = null;
        if (maxCostAmount != null) {
            if (maxCostCurrency == null || maxCostCurrency.isBlank()) {
                throw new IllegalArgumentException(
                        "ja.agent.budget.max-cost-currency must not be blank when maxCostAmount is set");
            }
            maxCost = new MoneyAmount(maxCostAmount, maxCostCurrency);
        }
        return RunBudget.builder()
                .maxModelCalls(maxModelCalls)
                .maxToolCalls(maxToolCalls)
                .maxInputTokens(maxInputTokens)
                .maxOutputTokens(maxOutputTokens)
                .maxTotalTokens(maxTotalTokens)
                .maxActiveDuration(maxActiveDuration)
                .deadline(deadline)
                .maxCost(maxCost)
                .costPolicy(costPolicy)
                .build();
    }

    /** Returns the maximum number of model calls per run, or {@code null} if uncapped. */
    public Integer getMaxModelCalls() {
        return maxModelCalls;
    }

    /** Sets the maximum number of model calls per run. */
    public void setMaxModelCalls(Integer maxModelCalls) {
        this.maxModelCalls = maxModelCalls;
    }

    /** Returns the maximum number of tool calls per run, or {@code null} if uncapped. */
    public Integer getMaxToolCalls() {
        return maxToolCalls;
    }

    /** Sets the maximum number of tool calls per run. */
    public void setMaxToolCalls(Integer maxToolCalls) {
        this.maxToolCalls = maxToolCalls;
    }

    /** Returns the maximum cumulative input tokens per run, or {@code null} if uncapped. */
    public Long getMaxInputTokens() {
        return maxInputTokens;
    }

    /** Sets the maximum cumulative input tokens per run. */
    public void setMaxInputTokens(Long maxInputTokens) {
        this.maxInputTokens = maxInputTokens;
    }

    /** Returns the maximum cumulative output tokens per run, or {@code null} if uncapped. */
    public Long getMaxOutputTokens() {
        return maxOutputTokens;
    }

    /** Sets the maximum cumulative output tokens per run. */
    public void setMaxOutputTokens(Long maxOutputTokens) {
        this.maxOutputTokens = maxOutputTokens;
    }

    /** Returns the maximum cumulative total tokens per run, or {@code null} if uncapped. */
    public Long getMaxTotalTokens() {
        return maxTotalTokens;
    }

    /** Sets the maximum cumulative total tokens per run. */
    public void setMaxTotalTokens(Long maxTotalTokens) {
        this.maxTotalTokens = maxTotalTokens;
    }

    /** Returns the maximum active duration excluding suspension waits, or {@code null} if uncapped. */
    public Duration getMaxActiveDuration() {
        return maxActiveDuration;
    }

    /** Sets the maximum active duration excluding suspension waits. */
    public void setMaxActiveDuration(Duration maxActiveDuration) {
        this.maxActiveDuration = maxActiveDuration;
    }

    /** Returns the absolute wall-clock deadline, or {@code null} if uncapped. */
    public Instant getDeadline() {
        return deadline;
    }

    /** Sets the absolute wall-clock deadline. */
    public void setDeadline(Instant deadline) {
        this.deadline = deadline;
    }

    /** Returns the optional monetary cost ceiling amount. */
    public BigDecimal getMaxCostAmount() {
        return maxCostAmount;
    }

    /** Sets the optional monetary cost ceiling amount. */
    public void setMaxCostAmount(BigDecimal maxCostAmount) {
        this.maxCostAmount = maxCostAmount;
    }

    /** Returns the ISO 3-letter currency code paired with {@link #getMaxCostAmount()}. */
    public String getMaxCostCurrency() {
        return maxCostCurrency;
    }

    /** Sets the ISO 3-letter currency code paired with {@link #getMaxCostAmount()}. */
    public void setMaxCostCurrency(String maxCostCurrency) {
        this.maxCostCurrency = maxCostCurrency;
    }

    /** Returns the pricing-strictness policy controlling missing-pricing behavior. */
    public CostPolicy getCostPolicy() {
        return costPolicy;
    }

    /** Sets the pricing-strictness policy controlling missing-pricing behavior. */
    public void setCostPolicy(CostPolicy costPolicy) {
        this.costPolicy = costPolicy == null ? CostPolicy.TRACK_IF_AVAILABLE : costPolicy;
    }
}
