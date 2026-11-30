package io.github.thunderz99.cosmos.impl.cosmosdb;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.thunderz99.cosmos.condition.Condition;
import io.github.thunderz99.cosmos.condition.SubConditionType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CosmosDatabaseImplJoinProjectionTest {

    @Test
    void projected_array_should_keep_the_source_of_a_nested_negated_elem_match() {
        var excluded = Condition.filter(SubConditionType.ELEM_MATCH, Map.of("tags.name", "Java")).not();
        var alternatives = Condition.filter(SubConditionType.OR, List.of(Condition.filter("tags.rank >", 2), excluded));
        var condition = Condition.filter(SubConditionType.AND, List.of(alternatives))
                .join(Set.of("tags")).returnAllSubArray(false);
        var keyMap = new LinkedHashMap<String, String[]>();

        var sql = CosmosDatabaseImpl.initJoinSelectPart(condition, condition.toQuerySpec(), keyMap);

        assertThat(sql).contains("ARRAY(SELECT VALUE s FROM s IN c[\"tags\"] WHERE",
                "s[\"rank\"] > @param000_tags__rank",
                "NOT( EXISTS( SELECT VALUE j2 FROM j2 IN c[\"tags\"] WHERE  (j2[\"name\"] = @param001_tags__name))")
                .doesNotContain("FROM j2 IN s");
        assertThat(keyMap).containsOnlyKeys("s0");
        assertThat(keyMap.get("s0")).containsExactly("tags");
    }
}
