package io.github.thunderz99.cosmos.condition;

import io.github.thunderz99.cosmos.impl.postgres.util.PGConditionUtil;
import io.github.thunderz99.cosmos.util.ConditionUtil;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ConditionSortTest {

    @Test
    void defaultSortShouldKeepTieBreakersForMongoAndPostgresOnly() {
        var condition = Condition.filter("memberId", "m1")
                .sort("beginDate", "ASC", "_ts", "ASC", "id", "ASC")
                .offset(500).limit(500);

        assertThat(condition.toQuerySpec().getQueryText())
                .endsWith(" ORDER BY c[\"beginDate\"] ASC OFFSET 500 LIMIT 500");
        assertThat(condition.sort).containsExactly("beginDate", "ASC", "_ts", "ASC", "id", "ASC");

        var mongoSort = ConditionUtil.toBsonSort(condition.sort).toBsonDocument();
        assertThat(mongoSort.keySet()).containsExactly("beginDate", "_ts", "id");
        assertThat(mongoSort.values()).allMatch(value -> value.asInt32().intValue() == 1);

        var postgresSql = PGConditionUtil.toQuerySpec("tenant", condition, "history").getQueryText();
        assertThat(postgresSql).endsWith("data->'beginDate' ASC, data->>'_ts' ASC, id ASC OFFSET 500 LIMIT 500");
    }

    @Test
    void cosmosDbMultiSortShouldBeCopiedAndCanBeDisabledIndependently() {
        var original = Condition.filter().sort("name.last", "desc", "id", "asc")
                .allowCosmosDbMultiSort(true);
        var copy = original.copy();

        assertThat(copy.toQuerySpec().getQueryText())
                .endsWith(" ORDER BY c[\"name\"][\"last\"] DESC, c[\"id\"] ASC OFFSET 0 LIMIT 100");
        assertThat(copy.allowCosmosDbMultiSort(false).toQuerySpec().getQueryText())
                .endsWith(" ORDER BY c[\"name\"][\"last\"] DESC OFFSET 0 LIMIT 100");
        assertThat(original.allowCosmosDbMultiSort).isTrue();
    }

    @Test
    void cosmosDbShouldKeepMultiFieldOrderForAggregatesAndRawSql() {
        var after = Condition.filter().sort("status", "ASC", "location", "DESC");
        var aggregate = Aggregate.function("COUNT(1) AS total").groupBy("status", "location")
                .conditionAfterAggregate(after);
        assertThat(Condition.filter().toQuerySpecForAggregate(aggregate).getQueryText())
                .contains(" ORDER BY agg[\"status\"] ASC, agg[\"location\"] DESC");

        var sql = "SELECT * FROM c ORDER BY c.status ASC, c.id DESC";
        assertThat(Condition.rawSql(sql).toQuerySpec().getQueryText()).isEqualTo(sql);
    }
}
