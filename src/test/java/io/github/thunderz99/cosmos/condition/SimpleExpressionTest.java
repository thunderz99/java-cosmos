package io.github.thunderz99.cosmos.condition;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SimpleExpressionTest {

    @Test
    void list_filters_should_use_the_supplied_alias() {
        for (var alias : List.of("c", "agg", "grouped")) {
            for (var operator : List.of("", "IN")) {
                var values = List.of("A", "B");
                var spec = new SimpleExpression("sheet.status", values, operator)
                        .toQuerySpec(new AtomicInteger(0), alias);

                assertThat(spec.getQueryText()).as("alias=%s, operator=%s", alias, operator)
                        .isEqualTo(" (ARRAY_CONTAINS(@param000_sheet__status, " + alias + "[\"sheet\"][\"status\"]))");
                assertThat(spec.getParameters()).containsExactly(
                        new CosmosSqlParameter("@param000_sheet__status", values));
            }

            // IN also accepts a scalar, which is normalized to a one-element list.
            var spec = new SimpleExpression("id", "UNIT001", "IN")
                    .toQuerySpec(new AtomicInteger(0), alias);
            assertThat(spec.getQueryText())
                    .isEqualTo(" (ARRAY_CONTAINS(@param000_id, " + alias + "[\"id\"]))");
            assertThat(spec.getParameters()).containsExactly(
                    new CosmosSqlParameter("@param000_id", List.of("UNIT001")));
        }
    }

    @Test
    void empty_lists_and_array_equality_should_preserve_aggregate_alias_semantics() {
        for (var operator : List.of("", "IN")) {
            var spec = new SimpleExpression("id", List.of(), operator)
                    .toQuerySpec(new AtomicInteger(0), "agg");
            assertThat(spec.getQueryText()).isEqualTo(" (1=0)");
            assertThat(spec.getParameters()).isEmpty();
        }

        for (var operator : List.of("=", "!=")) {
            for (var values : List.of(List.of(), List.of("A", "B"))) {
                var spec = new SimpleExpression("status", values, operator)
                        .toQuerySpec(new AtomicInteger(0), "agg");
                assertThat(spec.getQueryText())
                        .isEqualTo(" (agg[\"status\"] " + operator + " @param000_status)");
                assertThat(spec.getParameters()).containsExactly(
                        new CosmosSqlParameter("@param000_status", values));
            }
        }
    }

    @Test
    void buildArrayContains() {

        var params = new ArrayList<CosmosSqlParameter>();

        var queryText = SimpleExpression.buildArrayContains("skills", "@param001_skills", List.of("Java", "Python"), params, "c");

        assertThat(queryText).isEqualTo(" (ARRAY_CONTAINS(@param001_skills, c[\"skills\"]))");
        assertThat(params).hasSize(1);

        params.forEach( p -> {
            assertThat(p.getName()).isEqualTo("@param001_skills");
            var value = p.getValue();
            assertThat(value instanceof List).isTrue();
            var set = (List) value;
            assertThat(set.get(0)).isEqualTo("Java");
            assertThat(set.get(1)).isEqualTo("Python");
        });
    }

    @Test
    void equal_to_array_should_work() {

        var selectAlias = "c";
        {
            // Array contains
            var exp = new SimpleExpression("status", List.of("A", "B"));
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (ARRAY_CONTAINS(@param000_status, c[\"status\"]))");
            assertThat(params).hasSize(1);

            params.forEach( p -> {
                assertThat(p.getName()).isEqualTo("@param000_status");
                var value = p.getValue();
                assertThat(value instanceof List).isTrue();
                var set = (List) value;
                assertThat(set.get(0)).isEqualTo("A");
                assertThat(set.get(1)).isEqualTo("B");
            });

        }

        {
            // Array contains empty
            var exp = new SimpleExpression("status", List.of());
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (1=0)");
            assertThat(params).hasSize(0);

        }

        {
            // Array IN empty
            var exp = new SimpleExpression("status", List.of(), "IN");
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (1=0)");
            assertThat(params).hasSize(0);

        }

        {
            // Array equals
            var exp = new SimpleExpression("status", List.of("A", "B"), "=");
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (c[\"status\"] = @param000_status)");
            assertThat(params).hasSize(1);

            params.forEach( p -> {
                assertThat(p.getName()).isEqualTo("@param000_status");
                var value = p.getValue();
                assertThat(value instanceof List).isTrue();
                var set = (List) value;
                assertThat(set.get(0)).isEqualTo("A");
                assertThat(set.get(1)).isEqualTo("B");
            });

        }

        {
            // Array equals empty
            var exp = new SimpleExpression("status", List.of(), "=");
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (c[\"status\"] = @param000_status)");
            assertThat(params).hasSize(1);

            params.forEach( p -> {
                assertThat(p.getName()).isEqualTo("@param000_status");
                var value = p.getValue();
                assertThat(value instanceof List).isTrue();
                var set = (List) value;
                assertThat(set).hasSize(0);
            });

        }

        {
            // Array not equals empty
            var exp = new SimpleExpression("status", List.of(), "!=");
            var spec = exp.toQuerySpec(new AtomicInteger(0), selectAlias);
            var queryText = spec.getQueryText();
            var params = spec.getParameters();

            assertThat(queryText).isEqualTo(" (c[\"status\"] != @param000_status)");
            assertThat(params).hasSize(1);

            params.forEach(p -> {
                assertThat(p.getName()).isEqualTo("@param000_status");
                var value = p.getValue();
                assertThat(value instanceof List).isTrue();
                var set = (List) value;
                assertThat(set).hasSize(0);
            });

        }
    }

}
