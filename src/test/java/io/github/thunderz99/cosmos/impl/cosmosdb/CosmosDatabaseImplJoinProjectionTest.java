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
    void projected_array_should_filter_each_joined_element_with_array_contains_any() {
        var condition = Condition.filter("rooms.no ARRAY_CONTAINS_ANY", List.of(3, 9));

        assertRoomProjection(condition, "ARRAY_CONTAINS(@param000_rooms__no, x)");
    }

    @Test
    void projected_array_should_filter_each_joined_element_with_nested_array_contains_any() {
        var membership = Condition.filter("rooms.no ARRAY_CONTAINS_ANY", List.of(3, 9));
        var condition = Condition.filter(SubConditionType.OR, List.of(membership, Condition.filter("id", "id2")));

        assertRoomProjection(condition, "ARRAY_CONTAINS(@param000_rooms__no, x)");
    }

    @Test
    void projected_array_should_require_all_values_in_the_same_joined_element() {
        var condition = Condition.filter("rooms.no ARRAY_CONTAINS_ALL", List.of(2, 3));

        assertRoomProjection(condition, "x = @param000_rooms__no__0", "x = @param000_rooms__no__1");
    }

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

    private static void assertRoomProjection(Condition condition, String... comparisons) {
        condition.join(Set.of("rooms")).returnAllSubArray(false);
        var spec = condition.toQuerySpec();

        assertThat(condition.joinCondText).containsOnlyKeys("rooms");
        var keyMap = new LinkedHashMap<String, String[]>();
        var sql = CosmosDatabaseImpl.initJoinSelectPart(condition, spec, keyMap);

        assertThat(sql).contains("ARRAY(SELECT VALUE s FROM s IN c[\"rooms\"] WHERE")
                .doesNotContain("FROM x IN c[\"rooms\"][\"no\"]");
        for (var comparison : comparisons) {
            assertThat(sql).contains("FROM x IN s[\"no\"] WHERE " + comparison);
            assertThat(spec.getQueryText()).contains("FROM x IN j1[\"no\"] WHERE " + comparison);
        }
        assertThat(keyMap).containsOnlyKeys("s0");
        assertThat(keyMap.get("s0")).containsExactly("rooms");
    }
}
