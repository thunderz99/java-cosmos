package io.github.thunderz99.cosmos.condition;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SubQueryExpressionTest {

    @Test
    void array_subqueries_should_use_the_supplied_alias_and_keep_element_alias() {
        for (var alias : List.of("c", "agg", "grouped")) {
            for (var filterKey : List.of("", "name")) {
                var element = filterKey.isEmpty() ? "x" : "x[\"name\"]";
                var param = filterKey.isEmpty() ? "@param000_tags" : "@param000_tags__name";
                for (var operator : List.of("ARRAY_CONTAINS_ANY", "ARRAY_CONTAINS_ALL")) {
                    for (var value : List.of("Java", List.of("Java", "Python"))) {
                        var spec = new SubQueryExpression("tags", filterKey, value, operator)
                                .toQuerySpec(new AtomicInteger(0), alias);
                        var subquery = "EXISTS(SELECT VALUE x FROM x IN " + alias + "[\"tags\"] WHERE ";
                        if (value instanceof List<?> values) {
                            if ("ARRAY_CONTAINS_ANY".equals(operator)) {
                                assertThat(spec.getQueryText()).isEqualTo(
                                        " (" + subquery + "ARRAY_CONTAINS(" + param + ", " + element + ")))");
                                assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter(param, values));
                            } else {
                                assertThat(spec.getQueryText()).isEqualTo(
                                        " (" + subquery + element + " = " + param + "__0) AND "
                                                + subquery + element + " = " + param + "__1))");
                                assertThat(spec.getParameters()).containsExactly(
                                        new CosmosSqlParameter(param + "__0", "Java"),
                                        new CosmosSqlParameter(param + "__1", "Python"));
                            }
                        } else {
                            assertThat(spec.getQueryText()).isEqualTo(
                                    " (" + subquery + element + " = " + param + "))");
                            assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter(param, value));
                        }
                    }
                }
            }
        }
    }

    @Test
    void buildArrayContainsAny_should_work() {


        {
            /**
             * INPUT: "items", "", "@items_009", ["id001", "id002", "id005"], params
             * OUTPUT:
             * " (EXISTS(SELECT VALUE x FROM x IN c["items"] WHERE ARRAY_CONTAINS(@items_009, x)))"
             *
             *
             *
             */
            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAny("items", "", "@items_009", List.of("id001", "id002", "id005"), params, "c");
            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"items\"] WHERE ARRAY_CONTAINS(@items_009, x)))");
            assertThat(params).hasSize(1);
            var param = params.stream().collect(Collectors.toList()).get(0);
            assertThat(param.toJson()).isEqualTo(new CosmosSqlParameter("@items_009", List.of("id001", "id002", "id005")).toJson());
        }


        {
            /**
             * INPUT: "items", "id", "@items_id_010", ["id001", "id002", "id005"], params
             * OUTPUT:
             * " (EXISTS(SELECT VALUE x FROM x IN c["items"] WHERE ARRAY_CONTAINS(@items_id_010, x["id"])))"
             */

            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAny("items", "id", "@items_id_010", List.of("id001", "id002", "id005"), params, "c");

            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"items\"] WHERE ARRAY_CONTAINS(@items_id_010, x[\"id\"])))");
            assertThat(params).hasSize(1);
            var param = params.stream().collect(Collectors.toList()).get(0);
            assertThat(param.toJson()).isEqualTo(new CosmosSqlParameter("@items_id_010", List.of("id001", "id002", "id005")).toJson());


        }

        {
            /**
             * INPUT: "items", "name", "@items_name_010", "react", params
             */

            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAny("items", "name", "@items_name_010", "react", params, "c");

            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"items\"] WHERE x[\"name\"] = @items_name_010))");
            assertThat(params).hasSize(1);
            var param = params.stream().collect(Collectors.toList()).get(0);
            assertThat(param.toJson()).isEqualTo(new CosmosSqlParameter("@items_name_010", "react").toJson());


        }
    }

    @Test
    void buildArrayContainsAll_should_work() {


        {
            /**
             * INPUT: "items", "", "@items_009", ["id001", "id002", "id005"], params
             *
             */
            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAll("items", "", "@items_009", List.of("id001", "id002"), params, "c");
            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"items\"] WHERE x = @items_009__0) AND EXISTS(SELECT VALUE x FROM x IN c[\"items\"] WHERE x = @items_009__1))");
            assertThat(params).hasSize(2);
            var ps = List.copyOf(params);
            assertThat(ps.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@items_009__0", "id001").toJson());
            assertThat(ps.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@items_009__1", "id002").toJson());
        }


        {
            /**
             * INPUT: "tags", "name", "@param001_tags__name", ["react", "java"], params
             */

            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAll("tags", "name", "@param001_tags__name", List.of("react", "java"), params, "c");

            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x[\"name\"] = @param001_tags__name__0) AND EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x[\"name\"] = @param001_tags__name__1))");
            assertThat(params).hasSize(2);
            var ps = List.copyOf(params);
            assertThat(ps.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name__0", "react").toJson());
            assertThat(ps.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name__1", "java").toJson());

        }

        {
            /**
             * INPUT: "tags", "name", "@param001_tags__name", "react", params
             */

            var params = new ArrayList<CosmosSqlParameter>();
            var ret = SubQueryExpression.buildArrayContainsAny("tags", "name", "@param001_tags__name", "react", params, "c");

            assertThat(ret).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x[\"name\"] = @param001_tags__name))");
            assertThat(params).hasSize(1);
            var ps = List.copyOf(params);
            assertThat(ps.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name", "react").toJson());


        }
    }

    @Test
    void toQuerySpec_should_work() throws Exception {

        var selectAlias = "c";
        {
            //ARRAY_CONTAINS_ANY
            var exp = new SubQueryExpression("tags", "name", List.of("react", "java"), "ARRAY_CONTAINS_ANY");
            var paramIndex = new AtomicInteger(1);
            var querySpec = exp.toQuerySpec(paramIndex, selectAlias);

            assertThat(querySpec.getQueryText()).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE ARRAY_CONTAINS(@param001_tags__name, x[\"name\"])))");
            var params = querySpec.getParameters();
            assertThat(params).hasSize(1);
            var param = List.copyOf(params).get(0);
            assertThat(param.toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name", List.of("react", "java")).toJson());
        }

        {
            //ARRAY_CONTAINS_ALL
            var exp = new SubQueryExpression("tags", "name", List.of("react", "java"), "ARRAY_CONTAINS_ALL");
            var paramIndex = new AtomicInteger(1);
            var querySpec = exp.toQuerySpec(paramIndex, selectAlias);

            assertThat(querySpec.getQueryText()).isEqualTo(" (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x[\"name\"] = @param001_tags__name__0) AND EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x[\"name\"] = @param001_tags__name__1))");
            var params = querySpec.getParameters();
            assertThat(params).hasSize(2);
            var ps = List.copyOf(params);
            assertThat(ps.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name__0", "react").toJson());
            assertThat(ps.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__name__1", "java").toJson());
        }

    }

}
