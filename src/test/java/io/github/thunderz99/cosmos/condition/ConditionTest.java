package io.github.thunderz99.cosmos.condition;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Lists;
import com.microsoft.azure.documentdb.SqlParameter;
import com.microsoft.azure.documentdb.SqlParameterCollection;
import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import io.github.thunderz99.cosmos.util.JsonUtil;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConditionTest {

	@Test
	public void buildQuerySpec_should_get_correct_SQL() {

        var q = Condition.filter("fullName.last", "Hanks", //

                        "id", List.of("id001", "id002", "id005"), //
                        "age", 30) //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) AND (c[\"age\"] = @param002_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 30).toJson());
    }

	@Test
	public void buildQuerySpec_should_get_correct_SQL_for_Count() {

		var q = Condition.filter("fullName.last", "Hanks", //
				"id IN", List.of("id001", "id002", "id005"), //
				"age", 30) //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpecForCount();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT COUNT(1) FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) AND (c[\"age\"] = @param002_age)");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 30).toJson());
    }

	@Test
	public void buildQuerySpec_should_work_for_compare_operator() {

        var q = Condition.filter("fullName.last", "Hanks", //

                        "id IN", List.of("id001", "id002", "id005"), //
                        "age >=", 30, //
                        "fullName.last !=", "ABC") //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) AND (c[\"age\"] >= @param002_age) AND (c[\"fullName\"][\"last\"] != @param003_fullName__last) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 30).toJson());
        assertThat(params.get(3).toJson()).isEqualTo(new CosmosSqlParameter("@param003_fullName__last", "ABC").toJson());
    }

	@Test
	public void buildQuerySpec_should_work_for_str_operator() {

        var q = Condition.filter("fullName.last", "Hanks", //

                        "id IN", List.of("id001", "id002", "id005"), //
                        "age", 30, //
                        "fullName.first OR fullName.last STARTSWITH", "F", //
                        "fullName.last CONTAINS", "L", //
                        "skill ARRAY_CONTAINS", "Java") //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) AND (c[\"age\"] = @param002_age) AND ( (STARTSWITH(c[\"fullName\"][\"first\"], @param003_fullName__first)) OR (STARTSWITH(c[\"fullName\"][\"last\"], @param004_fullName__last)) ) AND (CONTAINS(c[\"fullName\"][\"last\"], @param005_fullName__last)) AND (ARRAY_CONTAINS(c[\"skill\"], @param006_skill)) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 30).toJson());
        assertThat(params.get(3).toJson()).isEqualTo(new CosmosSqlParameter("@param003_fullName__first", "F").toJson());
        assertThat(params.get(4).toJson()).isEqualTo(new CosmosSqlParameter("@param004_fullName__last", "F").toJson());
        assertThat(params.get(5).toJson()).isEqualTo(new CosmosSqlParameter("@param005_fullName__last", "L").toJson());
        assertThat(params.get(6).toJson()).isEqualTo(new CosmosSqlParameter("@param006_skill", "Java").toJson());
    }

	@Test
	public void buildQuerySpec_should_generate_SQL_for_fields() {

        var q = Condition.filter("fullName.last", "Hanks", //

                        "id IN", List.of("id001", "id002", "id005"), //
                        "age", 30) //
                .fields("id", "fullName.first", "age") //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo("SELECT VALUE {\"id\":c[\"id\"],\"fullName\":{\"first\":c[\"fullName\"][\"first\"]},\"age\":c[\"age\"]} FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) AND (c[\"age\"] = @param002_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20"
        );

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 30).toJson());
    }

	@Test
	public void buildQuerySpec_should_generate_SQL_for_nested_fields() {

		var q = Condition.filter("fullName.last", "Hanks") //
				.fields("contents.aa-bb-cc", "contents.xx-yy-zz", "age") //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT VALUE {\"contents\":{\"aa-bb-cc\":c[\"contents\"][\"aa-bb-cc\"],\"xx-yy-zz\":c[\"contents\"][\"xx-yy-zz\"]},\"age\":c[\"age\"]} FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params).hasSize(1);
        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
    }

	@Test
	public void generate_field_should_work() {
		assertThat(Condition.generateSelectByFields(Set.of("organization.primary-leader.name")))
				.isEqualTo("VALUE {\"organization\":{\"primary-leader\":{\"name\":c[\"organization\"][\"primary-leader\"][\"name\"]}}}");
	}

	@Test
	public void generate_field_should_throw_when_invalid_field() {
		for (var ch : List.of("{", "}", ",", "\"", "'")) {
			assertThatThrownBy(() -> Condition.generateSelectByFields(Set.of(ch))).isInstanceOf(IllegalArgumentException.class)
					.hasMessageContaining("field cannot").hasMessageContaining(ch);

		}

	}

	@Test
	public void buildQuerySpec_should_work_for_sub_cond_or() {
        {
            var q = Condition.filter("fullName.last", "Hanks", //
                    SubConditionType.OR,
                    List.of(Condition.filter("position", "leader"), Condition.filter("organization", "executive")), //
                    "age", 30) //
                    .sort("_ts", "DESC") //
                    .offset(10) //
                    .limit(20) //
                    .toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND ((c[\"position\"] = @param001_position) OR (c[\"organization\"] = @param002_organization)) AND (c[\"age\"] = @param003_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

            var params = List.copyOf(q.getParameters());

            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_position", "leader").toJson());
            assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_organization", "executive").toJson());
            assertThat(params.get(3).toJson()).isEqualTo(new CosmosSqlParameter("@param003_age", 30).toJson());
        }

        {
            //sub query in single condition without a List
            var q = Condition.filter(SubConditionType.OR,
                    Condition.filter("position", "leader"))
                    .toQuerySpec();
            assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE ((c[\"position\"] = @param000_position)) OFFSET 0 LIMIT 100");
            var params = List.copyOf(q.getParameters());
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
        }

        {
            //multiple SUB_COND_OR s
            var q = Condition.filter(
                            SubConditionType.OR,
                            Condition.filter("position", "leader"),
                            SubConditionType.OR + " 2",
                            Condition.filter("address", "London")
                    )
                    .toQuerySpec();
            assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE ((c[\"position\"] = @param000_position)) AND ((c[\"address\"] = @param001_address)) OFFSET 0 LIMIT 100");
            var params = List.copyOf(q.getParameters());
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_address", "London").toJson());
        }
    }

    @Test
    public void buildQuerySpec_should_work_for_and_nested_with_or() {

        var q = Condition.filter("isChecked", true,
                        "$OR or_first ",
                        List.of(Condition.filter("id_A", "value_A"),
                                Condition.filter("id_B", "value_B", "id_C", "value_C")))
                .toQuerySpec();


        assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE (c[\"isChecked\"] = @param000_isChecked) AND ((c[\"id_A\"] = @param001_id_A) OR (c[\"id_B\"] = @param002_id_B) AND (c[\"id_C\"] = @param003_id_C)) OFFSET 0 LIMIT 100");
    }

    @Test
    public void buildQuerySpec_should_work_for_sub_cond_or_from_the_beginning() {

        var q = Condition.filter( //
                        SubConditionType.OR,
                        List.of(Condition.filter("position", "leader"), Condition.filter("organization", "executive")) //
                ) //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE ((c[\"position\"] = @param000_position) OR (c[\"organization\"] = @param001_organization)) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_organization", "executive").toJson());
    }


	@Test
	public void buildQuerySpec_should_work_for_sub_cond_and() {

        {
            // SUB_COND_AND mixed with sort, offset, limit
            var q = Condition.filter( //
                    SubConditionType.AND,
                    List.of(Condition.filter("position", "leader"), Condition.filter("organization", "executive")) //
            ) //
                    .sort("_ts", "DESC") //
                    .offset(10) //
                    .limit(20) //
                    .toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM c WHERE ((c[\"position\"] = @param000_position) AND (c[\"organization\"] = @param001_organization)) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

            var params = List.copyOf(q.getParameters());

            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_organization", "executive").toJson());
        }

        {
            //sub query in single condition without a List
            var q = Condition.filter(SubConditionType.AND,
                    Condition.filter("position", "leader"))
                    .toQuerySpec();
            assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE ((c[\"position\"] = @param000_position)) OFFSET 0 LIMIT 100");
            var params = List.copyOf(q.getParameters());
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
        }

        {
            //multiple SUB_COND_AND s
            var q = Condition.filter(
                    SubConditionType.AND,
                    Condition.filter("position", "leader"),
                    SubConditionType.AND + " another",
                    List.of(Condition.rawSql("1=1"))
            )
                    .toQuerySpec();
            assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE ((c[\"position\"] = @param000_position)) AND (1=1) OFFSET 0 LIMIT 100");
            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(1);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_position", "leader").toJson());
        }
    }

	@Test
	public void buildQuerySpec_should_work_for_empty() {

		var q = Condition.filter().toQuerySpec();

		assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c OFFSET 0 LIMIT 100");

		assertThat(q.getParameters()).isEmpty();

	}

	@Test
	public void buildQuerySpec_should_work_for_empty_sub_query() {

        {
            var q = Condition.filter(SubConditionType.OR, //
                    List.of()).toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).isEmpty();
        }

        {
            var q = Condition.filter(SubConditionType.OR, //
                    List.of(Condition.filter("id", 1))).toQuerySpec();

            assertThat(q.getQueryText().trim())
                    .isEqualTo("SELECT * FROM c WHERE ((c[\"id\"] = @param000_id)) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(1);
        }

        {
            var q = Condition.filter("id", 1, SubConditionType.AND, //
                    List.of()).toQuerySpec();

            assertThat(q.getQueryText().trim())
                    .isEqualTo("SELECT * FROM c WHERE (c[\"id\"] = @param000_id) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(1);
        }

        {
            var q = Condition.filter(SubConditionType.AND, //
                    List.of(Condition.filter(), Condition.filter())).toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(0);
        }

        {
            var q = Condition.filter("id", 1, SubConditionType.OR, //
                    List.of(Condition.filter())).toQuerySpec();

            assertThat(q.getQueryText().trim())
                    .isEqualTo("SELECT * FROM c WHERE (c[\"id\"] = @param000_id) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(1);
        }

        {
            var q = Condition.filter("id", 1, SubConditionType.OR, //
                    List.of(Condition.filter(), Condition.filter("name", "Tom"))).toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM c WHERE (c[\"id\"] = @param000_id) AND ((c[\"name\"] = @param001_name)) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(2);
        }

    }

	@Test
	public void buildQuerySpec_should_work_for_raw_cond() {

        {
            // use SUB_COND_AND and Condition.rawSql
            var q = Condition.filter("open", true, //
                    SubConditionType.AND, //
                    List.of(Condition.rawSql("1=1"))).toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c WHERE (c[\"open\"] = @param000_open) AND (1=1) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(1);

        }

        {
            // use SUB_COND_AND and Condition.rawSql

            var params = new SqlParameterCollection(new SqlParameter("@raw_param_status", "%enroll%"));

            var q = Condition.filter("open", true, //
                    SubConditionType.AND, //
                    List.of(Condition.rawSql("c.status LIKE @raw_param_status", params))).toQuerySpec();

            assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c WHERE (c[\"open\"] = @param000_open) AND (c.status LIKE @raw_param_status) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(2);

            var valueMap = Map.of("@raw_param_status", "%enroll%", "@param000_open", true);
            q.getParameters().forEach(param -> {
                String paramName = param.getName();
                assertThat(paramName.equals("@param000_open") || paramName.equals("@raw_param_status"));

                assertThat(param.getValue()).isEqualTo(valueMap.get(paramName));
            });

        }

	}


	@Test
	public void buildQuerySpec_should_work_empty_list() {

		{
			var q = Condition.filter("id", List.of()).toQuerySpec();

			assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c WHERE (1=0) OFFSET 0 LIMIT 100");
			assertThat(q.getParameters()).isEmpty();
		}

		{
			var q = Condition.filter("id", List.of(), "name", "Tom").toQuerySpec();

			assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c WHERE (1=0) AND (c[\"name\"] = @param001_name) OFFSET 0 LIMIT 100");
            assertThat(q.getParameters()).hasSize(1);
		}

		{
			var q = Condition.filter("name", "Tom", "id", List.of()).toQuerySpec();

			assertThat(q.getQueryText().trim()).isEqualTo("SELECT * FROM c WHERE (c[\"name\"] = @param000_name) AND (1=0) OFFSET 0 LIMIT 100");
			assertThat(q.getParameters()).hasSize(1);
		}


	}

	@Test
	public void buildQuerySpec_should_work_for_LIKE() {

        var q = Condition.filter("fullName.last", "Hanks", //
                        "fullName.first LIKE", "%om%", //
                        "age >", 20 //
                )
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (c[\"fullName\"][\"first\"] LIKE @param001_fullName__first) AND (c[\"age\"] > @param002_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_fullName__first", "%om%").toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 20).toJson());
    }

	@Test
	public void buildQuerySpec_should_work_for_ARRAY_CONTAINS_ANY() {

        var q = Condition.filter("fullName.last", "Hanks", //
                        "tags ARRAY_CONTAINS_ANY", List.of("id001", "id002", "id005"), //
                        "age >", 20 //
                )
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE ARRAY_CONTAINS(@param001_tags, x))) AND (c[\"age\"] > @param002_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags", List.of("id001", "id002", "id005")).toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 20).toJson());
    }

	@Test
	public void buildQuerySpec_should_work_for_ARRAY_CONTAINS_ALL() {

        var q = Condition.filter("fullName.last", "Hanks", //
                        "tags ARRAY_CONTAINS_ALL", List.of("id001", "id002"), //
                        "age >", 20 //
                )
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x = @param001_tags__0) AND EXISTS(SELECT VALUE x FROM x IN c[\"tags\"] WHERE x = @param001_tags__1)) AND (c[\"age\"] > @param002_age) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__0", "id001").toJson());
        assertThat(params.get(2).toJson()).isEqualTo(new CosmosSqlParameter("@param001_tags__1", "id002").toJson());
        assertThat(params.get(3).toJson()).isEqualTo(new CosmosSqlParameter("@param002_age", 20).toJson());
    }

	@Test
	public void generateAggregateSelect_should_work() {
		{
			var aggregate = Aggregate.function("COUNT(1)");
			assertThat(Condition.generateAggregateSelect(aggregate)).isEqualTo("COUNT(1)");
		}
		{
			var aggregate = Aggregate.function("COUNT(1) AS facetCount").groupBy("status", "location.state");
			assertThat(Condition.generateAggregateSelect(aggregate)).isEqualTo("COUNT(1) AS facetCount, c[\"status\"], c[\"location\"][\"state\"]");
		}
	}

	@Test
	public void buildQuerySpec_should_work_for_aggregate() {

		{
            //pure aggregate
            var aggregate = Aggregate.function("COUNT(1) AS facetCount").groupBy("status", "location");
            var q = Condition.filter() //
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c GROUP BY c[\"status\"], c[\"location\"]");

            var params = List.copyOf(q.getParameters());
            assertThat(params).isEmpty();

        }

        {
            // with filter
            var aggregate = Aggregate.function("COUNT(1) AS facetCount").groupBy("status", "location");
            var q = Condition.filter("age >=", 20) //
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(1);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());

        }

        {
            // with inner offset / limit. inner offset / limit will be ignored
            var aggregate = Aggregate.function("COUNT(1) AS facetCount").groupBy("status", "location");
            var q = Condition.filter("age >=", 20).offset(5).limit(10) //
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(1);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());

        }

        {
            // with order by. inner order by will be ignored
            var aggregate = Aggregate.function("COUNT(1) AS facetCount").groupBy("status", "location");
            var q = Condition.filter("age >=", 20).sort("status", "ASC") //
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(1);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());

        }
    }

    @Test
    public void buildQuerySpec_should_work_for_aggregate_with_conditionAfterAgg() {

        {
            // with filter and filter after agg
            var aggregate = Aggregate.function("COUNT(1) AS facetCount")
                    .groupBy("status", "location")
                    .conditionAfterAggregate(Condition.filter("facetCount >", 1)); // outer filter
            var q = Condition.filter("age >=", 20) // inner filter
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM (SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]) agg WHERE (agg[\"facetCount\"] > @param001_facetCount) OFFSET 0 LIMIT 100");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(2);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_facetCount", 1).toJson());

        }

        {
            // with filter and filter after agg, with outer order by
            var aggregate = Aggregate.function("COUNT(1) AS facetCount")
                    .groupBy("status", "location")
                    .conditionAfterAggregate(Condition.filter("facetCount >", 1) // outer filter
                            .sort("facetCount", "DESC") // add sort
                    );
            var q = Condition.filter("age >=", 20) // inner filter
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM (SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]) agg WHERE (agg[\"facetCount\"] > @param001_facetCount) ORDER BY agg[\"facetCount\"] DESC OFFSET 0 LIMIT 100");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(2);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_facetCount", 1).toJson());

        }

        {
            // with filter and filter after agg, with offset / limit
            var aggregate = Aggregate.function("COUNT(1) AS facetCount")
                    .groupBy("status", "location")
                    .conditionAfterAggregate(Condition.filter("facetCount >", 1)
                            .sort("facetCount", "DESC")
                            .offset(5).limit(10) // add offset / limit
                    );
            var q = Condition.filter("age >=", 20) // outer filter
                    .toQuerySpecForAggregate(aggregate);

            assertThat(q.getQueryText().trim()).isEqualTo(
                    "SELECT * FROM (SELECT COUNT(1) AS facetCount, c[\"status\"], c[\"location\"] FROM c WHERE (c[\"age\"] >= @param000_age) GROUP BY c[\"status\"], c[\"location\"]) agg WHERE (agg[\"facetCount\"] > @param001_facetCount) ORDER BY agg[\"facetCount\"] DESC OFFSET 5 LIMIT 10");

            var params = List.copyOf(q.getParameters());
            assertThat(params).hasSize(2);
            assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_age", 20).toJson());
            assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_facetCount", 1).toJson());

        }


    }

    @Test
    void aggregate_list_filter_should_use_outer_alias_with_sort_and_pagination() {
        var ids = List.of("UNIT001", "UNIT002");
        var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy("id")
                .conditionAfterAggregate(Condition.filter("id", ids)
                        .sort("id", "DESC").offset(1).limit(1));
        var spec = Condition.filter("_partition", "Users").toQuerySpecForAggregate(aggregate);

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"id\"] FROM c"
                        + " WHERE (c[\"_partition\"] = @param000__partition) GROUP BY c[\"id\"]) agg"
                        + " WHERE (ARRAY_CONTAINS(@param001_id, agg[\"id\"]))"
                        + " ORDER BY agg[\"id\"] DESC OFFSET 1 LIMIT 1");
        assertThat(spec.getParameters()).containsExactly(
                new CosmosSqlParameter("@param000__partition", "Users"),
                new CosmosSqlParameter("@param001_id", ids));
    }

    @Test
    void nested_conditions_should_preserve_ordinary_inner_and_outer_query_scopes() {
        var ids = List.of("UNIT001", "UNIT002");
        for (var operator : List.of(SubConditionType.AND, SubConditionType.OR, SubConditionType.NOT)) {
            var condition = Condition.filter(operator, List.of(
                    Condition.filter("id", ids), Condition.filter("id !=", "UNIT003")));
            var joiner = SubConditionType.OR.equals(operator) ? " OR " : " AND ";
            var predicate = "((ARRAY_CONTAINS(@param000_id, $alias[\"id\"]))" + joiner
                    + "($alias[\"id\"] != @param001_id))";
            if (SubConditionType.NOT.equals(operator)) {
                predicate = "NOT( " + predicate + ")";
            }

            var ordinary = condition.toQuerySpec();
            assertThat(ordinary.getQueryText()).as("ordinary %s", operator)
                    .isEqualTo("SELECT * FROM c WHERE " + predicate.replace("$alias", "c")
                            + " OFFSET 0 LIMIT 100");

            var inner = condition.toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("id"));
            assertThat(inner.getQueryText()).as("before aggregate %s", operator)
                    .isEqualTo("SELECT COUNT(1) AS counts, c[\"id\"] FROM c WHERE "
                            + predicate.replace("$alias", "c") + " GROUP BY c[\"id\"]");

            var outer = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("id")
                            .conditionAfterAggregate(condition));
            assertThat(outer.getQueryText()).as("after aggregate %s", operator)
                    .isEqualTo("SELECT * FROM (SELECT COUNT(1) AS counts, c[\"id\"] FROM c GROUP BY c[\"id\"]) agg"
                            + " WHERE " + predicate.replace("$alias", "agg") + " OFFSET 0 LIMIT 100");
            for (var spec : List.of(ordinary, inner, outer)) {
                assertThat(spec.getParameters()).containsExactly(
                        new CosmosSqlParameter("@param000_id", ids),
                        new CosmosSqlParameter("@param001_id", "UNIT003"));
            }
        }
    }

    @Test
    void aggregate_multilevel_conditions_should_preserve_aliases_and_parameter_indices() {
        var ids = List.of("UNIT001", "UNIT002");
        var outer = Condition.filter(SubConditionType.OR, List.of(
                Condition.filter(SubConditionType.AND, List.of(
                        Condition.filter("id", ids), Condition.filter("counts >", 1))),
                Condition.filter(SubConditionType.NOT, List.of(Condition.filter("id", "UNIT003")))));
        var spec = Condition.filter("id", "UNIT001").toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS counts").groupBy("id")
                        .conditionAfterAggregate(outer));

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"id\"] FROM c"
                        + " WHERE (c[\"id\"] = @param000_id) GROUP BY c[\"id\"]) agg"
                        + " WHERE (((ARRAY_CONTAINS(@param001_id, agg[\"id\"])) AND (agg[\"counts\"] > @param002_counts))"
                        + " OR NOT( ((agg[\"id\"] = @param003_id)))) OFFSET 0 LIMIT 100");
        assertThat(spec.getParameters()).containsExactly(
                new CosmosSqlParameter("@param000_id", "UNIT001"),
                new CosmosSqlParameter("@param001_id", ids),
                new CosmosSqlParameter("@param002_counts", 1),
                new CosmosSqlParameter("@param003_id", "UNIT003"));
    }

    @Test
    void aggregate_shorthand_or_should_use_outer_alias_for_each_list_filter() {
        var ids = List.of("UNIT001", "UNIT002");
        var spec = Condition.filter().toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS counts").groupBy("id", "status")
                        .conditionAfterAggregate(Condition.filter("id OR status", ids)));

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"id\"], c[\"status\"] FROM c"
                        + " GROUP BY c[\"id\"], c[\"status\"]) agg"
                        + " WHERE ( (ARRAY_CONTAINS(@param000_id, agg[\"id\"])) OR (ARRAY_CONTAINS(@param001_status, agg[\"status\"])) )"
                        + " OFFSET 0 LIMIT 100");
        assertThat(spec.getParameters()).containsExactly(
                new CosmosSqlParameter("@param000_id", ids),
                new CosmosSqlParameter("@param001_status", ids));
    }

    @Test
    void aggregate_array_subqueries_should_use_outer_alias_for_the_array_source() {
        for (var operator : List.of("ARRAY_CONTAINS_ANY", "ARRAY_CONTAINS_ALL")) {
            var values = List.of("Java", "Python");
            var spec = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("tags")
                            .conditionAfterAggregate(Condition.filter("tags " + operator, values)));
            assertThat(spec.getQueryText()).as(operator)
                    .startsWith("SELECT * FROM (SELECT COUNT(1) AS counts, c[\"tags\"] FROM c GROUP BY c[\"tags\"]) agg WHERE")
                    .contains("FROM x IN agg[\"tags\"] WHERE")
                    .doesNotContain("FROM x IN c[\"tags\"]")
                    .endsWith(" OFFSET 0 LIMIT 100");
            if ("ARRAY_CONTAINS_ANY".equals(operator)) {
                assertThat(spec.getQueryText()).contains("ARRAY_CONTAINS(@param000_tags, x)");
                assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter("@param000_tags", values));
            } else {
                assertThat(spec.getQueryText()).contains("x = @param000_tags__0", "x = @param000_tags__1");
                assertThat(spec.getParameters()).containsExactly(
                        new CosmosSqlParameter("@param000_tags__0", "Java"),
                        new CosmosSqlParameter("@param000_tags__1", "Python"));
            }
        }
    }

    @Test
    void aggregate_nested_join_conditions_should_use_outer_and_element_aliases() {
        var values = List.of("Java");
        for (var operator : List.of(SubConditionType.AND, SubConditionType.OR, SubConditionType.NOT)) {
            var condition = Condition.filter(operator, List.of(Condition.filter("tags.name", values)))
                    .join(Set.of("tags"));
            var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy("tags");

            assertThat(condition.toQuerySpec().getQueryText()).as("ordinary %s", operator)
                    .contains("FROM j1 IN c[\"tags\"]", "ARRAY_CONTAINS(@param000_tags__name, j1[\"name\"])");
            assertThat(condition.toQuerySpecForAggregate(aggregate).getQueryText()).as("before aggregate %s", operator)
                    .contains("FROM j1 IN c[\"tags\"]", "ARRAY_CONTAINS(@param000_tags__name, j1[\"name\"])");

            var outer = Condition.filter().toQuerySpecForAggregate(aggregate.conditionAfterAggregate(condition));
            assertThat(outer.getQueryText()).as("after aggregate %s", operator)
                    .contains("FROM j1 IN agg[\"tags\"]", "ARRAY_CONTAINS(@param000_tags__name, j1[\"name\"])")
                    .doesNotContain("FROM j1 IN c[\"tags\"]", "agg[\"tags\"][\"name\"]");
            assertThat(outer.getParameters()).containsExactly(new CosmosSqlParameter("@param000_tags__name", values));
        }
    }

    @Test
    void aggregate_multilevel_join_should_keep_scalar_or_branch_outside_exists() {
        var tags = List.of("Java");
        var nested = Condition.filter(SubConditionType.OR, List.of(
                Condition.filter("tags.name", tags), Condition.filter("counts >", 1)));
        var after = Condition.filter(SubConditionType.AND, List.of(nested)).join(Set.of("tags"));
        var spec = Condition.filter().toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS counts").groupBy("tags").conditionAfterAggregate(after));

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"tags\"] FROM c GROUP BY c[\"tags\"]) agg"
                        + " WHERE ((EXISTS( SELECT VALUE j1 FROM j1 IN agg[\"tags\"]"
                        + " WHERE  (ARRAY_CONTAINS(@param000_tags__name, j1[\"name\"])))"
                        + " OR (agg[\"counts\"] > @param001_counts))) OFFSET 0 LIMIT 100");
        assertThat(spec.getParameters()).containsExactly(
                new CosmosSqlParameter("@param000_tags__name", tags),
                new CosmosSqlParameter("@param001_counts", 1));

        assertThat(nested.join).isEmpty();
        assertThat(after.toQuerySpec().getQueryText()).contains(
                "FROM j2 IN c[\"tags\"] WHERE ((ARRAY_CONTAINS(@param000_tags__name, j2[\"name\"]))"
                        + " OR (c[\"counts\"] > @param001_counts))");
    }

    @Test
    void aggregate_nested_elem_match_should_join_inherited_array_once() {
        var filters = new LinkedHashMap<String, Object>();
        filters.put("tags.name", "Java");
        filters.put("tags.active", true);
        for (var localJoin : List.of(Set.<String>of(), Set.of("tags"))) {
            var elemMatch = Condition.filter(SubConditionType.ELEM_MATCH, filters).join(localJoin);
            var after = Condition.filter(SubConditionType.OR, List.of(
                    elemMatch, Condition.filter("counts >", 1))).join(Set.of("tags"));
            var spec = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("tags").conditionAfterAggregate(after));

            assertThat(spec.getQueryText()).isEqualTo(
                    "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"tags\"] FROM c GROUP BY c[\"tags\"]) agg"
                            + " WHERE (EXISTS( SELECT VALUE j2 FROM j2 IN agg[\"tags\"]"
                            + " WHERE  (j2[\"name\"] = @param000_tags__name) AND  (j2[\"active\"] = @param001_tags__active))"
                            + " OR (agg[\"counts\"] > @param002_counts)) OFFSET 0 LIMIT 100");
            assertThat(spec.getParameters()).containsExactly(
                    new CosmosSqlParameter("@param000_tags__name", "Java"),
                    new CosmosSqlParameter("@param001_tags__active", true),
                    new CosmosSqlParameter("@param002_counts", 1));
        }
    }

    @Test
    void aggregate_array_subquery_should_not_be_wrapped_in_another_join() {
        for (var operator : List.of(SubConditionType.AND, SubConditionType.NOT)) {
            var after = Condition.filter(operator, List.of(
                    Condition.filter("tags ARRAY_CONTAINS_ANY name", List.of("Java"))))
                    .join(Set.of("tags"));
            var spec = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("tags").conditionAfterAggregate(after));

            assertThat(spec.getQueryText()).as(operator)
                    .contains("EXISTS(SELECT VALUE x FROM x IN agg[\"tags\"]"
                            + " WHERE ARRAY_CONTAINS(@param000_tags__name, x[\"name\"]))")
                    .doesNotContain("FROM j");
            if (SubConditionType.NOT.equals(operator)) {
                assertThat(spec.getQueryText()).contains("WHERE NOT(");
            }
        }
    }

    @Test
    void aggregate_array_membership_should_join_the_parent_of_a_nested_array() {
        var values = List.of(2, 3);
        for (var operator : List.of(SubQueryExpression.ARRAY_CONTAINS_ANY, SubQueryExpression.ARRAY_CONTAINS_ALL)) {
            var membership = Condition.filter("rooms.no " + operator, values);
            var after = Condition.filter(SubConditionType.AND, List.of(membership)).join(Set.of("rooms"));
            var spec = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("rooms").conditionAfterAggregate(after));

            assertThat(spec.getQueryText()).as(operator)
                    .contains("FROM j1 IN agg[\"rooms\"] WHERE", "FROM x IN j1[\"no\"] WHERE")
                    .doesNotContain("FROM x IN agg[\"rooms\"][\"no\"]");
            if (SubQueryExpression.ARRAY_CONTAINS_ANY.equals(operator)) {
                assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter("@param000_rooms__no", values));
            } else {
                assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter("@param000_rooms__no__0", 2),
                        new CosmosSqlParameter("@param000_rooms__no__1", 3));
            }
        }
    }

    @Test
    void aggregate_shorthand_or_should_join_only_the_array_branch() {
        var after = Condition.filter("tags.rank OR tagsCount >", 1).join(Set.of("tags"));
        var spec = Condition.filter().toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS tagsCount").groupBy("tags").conditionAfterAggregate(after));

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS tagsCount, c[\"tags\"] FROM c GROUP BY c[\"tags\"]) agg"
                        + " WHERE ( EXISTS( SELECT VALUE j1 FROM j1 IN agg[\"tags\"]"
                        + " WHERE  (j1[\"rank\"] > @param000_tags__rank))"
                        + " OR (agg[\"tagsCount\"] > @param001_tagsCount) ) OFFSET 0 LIMIT 100");
        assertThat(spec.getParameters()).containsExactly(
                new CosmosSqlParameter("@param000_tags__rank", 1),
                new CosmosSqlParameter("@param001_tagsCount", 1));
    }

    @Test
    void aggregate_nested_not_should_keep_negation_inside_the_array_join() {
        var arrayFilter = Condition.filter("tags.name", "Java");
        var negatedGroup = Condition.filter(SubConditionType.NOT, List.of(arrayFilter));
        var negatedFilter = Condition.filter("tags.name", "Java").not();
        for (var negative : List.of(negatedGroup, negatedFilter)) {
            var after = Condition.filter(SubConditionType.AND, List.of(negative)).join(Set.of("tags"));
            var spec = Condition.filter().toQuerySpecForAggregate(
                    Aggregate.function("COUNT(1) AS counts").groupBy("tags").conditionAfterAggregate(after));

            assertThat(spec.getQueryText()).containsPattern(
                    "EXISTS\\( SELECT VALUE j1 FROM j1 IN agg\\[\"tags\"\\] WHERE +NOT\\(.*j1\\[\"name\"\\]");
            assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter("@param000_tags__name", "Java"));
        }
    }

    @Test
    void negated_elem_match_should_bind_the_inherited_join_before_negation() {
        var filters = new LinkedHashMap<String, Object>();
        filters.put("tags.name", "Java");
        filters.put("tags.active", true);
        for (var negated : List.of(
                Condition.filter(SubConditionType.NOT, List.of(Condition.filter(SubConditionType.ELEM_MATCH, filters))),
                Condition.filter(SubConditionType.ELEM_MATCH, filters).not())) {
            var condition = Condition.filter(SubConditionType.AND, List.of(
                    Condition.filter(SubConditionType.OR, List.of(negated, Condition.filter("id", "fallback")))))
                    .join(Set.of("tags")).returnAllSubArray(false);

            assertNegatedJoinInAllQueryScopes(condition,
                    "NOT\\(.*EXISTS\\( SELECT VALUE j2 FROM j2 IN \\$alias\\[\"tags\"\\]"
                            + " WHERE +\\(j2\\[\"name\"\\] = @param000_tags__name\\) AND +"
                            + "\\(j2\\[\"active\"\\] = @param001_tags__active\\)\\)\\)+ OR "
                            + "\\(\\$alias\\[\"id\"\\] = @param002_id\\)",
                    List.of(new CosmosSqlParameter("@param000_tags__name", "Java"),
                            new CosmosSqlParameter("@param001_tags__active", true),
                            new CosmosSqlParameter("@param002_id", "fallback")), "tags", "id");
            assertThat(condition.joinCondText).isEmpty();
        }
    }

    @Test
    void negated_predicates_should_bind_each_join_before_combining_them() {
        var operands = List.of(Condition.filter("tags.name", "Java"),
                Condition.filter("categories.name", "Backend"));
        var paths = new LinkedHashSet<>(List.of("tags", "categories"));
        for (var joiner : List.of(SubConditionType.AND, SubConditionType.OR)) {
            var group = Condition.filter(joiner, operands);
            for (var negated : List.of(Condition.filter(SubConditionType.NOT, List.of(group)), group.copy().not())) {
                var condition = Condition.filter(SubConditionType.AND, List.of(negated))
                        .join(paths).returnAllSubArray(false);
                assertNegatedJoinInAllQueryScopes(condition,
                        "NOT\\(.*EXISTS\\( SELECT VALUE j1 FROM j1 IN \\$alias\\[\"tags\"\\]"
                                + " WHERE +\\(j1\\[\"name\"\\] = @param000_tags__name\\)\\) "
                                + joiner.substring(1) + " EXISTS\\( SELECT VALUE j2 FROM j2 IN \\$alias\\[\"categories\"\\]"
                                + " WHERE +\\(j2\\[\"name\"\\] = @param001_categories__name\\)\\)",
                        List.of(new CosmosSqlParameter("@param000_tags__name", "Java"),
                                new CosmosSqlParameter("@param001_categories__name", "Backend")), "tags", "categories");
                assertThat(condition.joinCondText).isEmpty();
            }
        }
    }

    @Test
    void negated_elem_match_and_array_membership_should_bind_each_array() {
        var values = List.of(2, 3);
        for (var operator : List.of(SubQueryExpression.ARRAY_CONTAINS_ANY, SubQueryExpression.ARRAY_CONTAINS_ALL)) {
            var condition = Condition.filter(SubConditionType.ELEM_MATCH, Map.of("tags.name", "Java"),
                    "rooms.no " + operator, values).join(Set.of("tags", "rooms")).not();
            var parameters = new ArrayList<>(List.of(new CosmosSqlParameter("@param000_tags__name", "Java")));
            if (SubQueryExpression.ARRAY_CONTAINS_ANY.equals(operator)) {
                parameters.add(new CosmosSqlParameter("@param001_rooms__no", values));
            } else {
                parameters.add(new CosmosSqlParameter("@param001_rooms__no__0", 2));
                parameters.add(new CosmosSqlParameter("@param001_rooms__no__1", 3));
            }

            assertNegatedJoinInAllQueryScopes(condition,
                    "NOT\\(.*FROM j1 IN \\$alias\\[\"tags\"\\].* AND EXISTS\\( SELECT VALUE j2 FROM j2 IN "
                            + "\\$alias\\[\"rooms\"\\] WHERE .*FROM x IN j2\\[\"no\"\\]",
                    parameters, "tags", "rooms");
        }
    }

    @Test
    void nested_negation_should_count_array_membership_on_a_separate_join_path() {
        var values = List.of(2, 3);
        var condition = Condition.filter(SubConditionType.NOT, List.of(Condition.filter("tags.name", "Java"),
                        Condition.filter("rooms.no ARRAY_CONTAINS_ANY", values)))
                .join(Set.of("tags", "rooms"));

        assertNegatedJoinInAllQueryScopes(condition,
                "NOT\\(.*FROM j1 IN \\$alias\\[\"tags\"\\].* AND EXISTS\\( SELECT VALUE j2 FROM j2 IN "
                        + "\\$alias\\[\"rooms\"\\] WHERE .*FROM x IN j2\\[\"no\"\\]",
                List.of(new CosmosSqlParameter("@param000_tags__name", "Java"),
                        new CosmosSqlParameter("@param001_rooms__no", values)), "tags", "rooms");
    }

    @Test
    void single_join_negation_should_keep_element_semantics_with_an_unused_join() {
        var tag = Condition.filter("tags.name", "Java");
        for (var operands : List.of(List.of(tag), List.of(tag, Condition.filter("categories.name", List.of())),
                List.of(tag, Condition.filter("categories.codes ARRAY_CONTAINS_ALL", List.of())))) {
            var condition = Condition.filter(SubConditionType.NOT, operands)
                    .join(new LinkedHashSet<>(List.of("categories", "tags"))).returnAllSubArray(false);
            assertNegatedJoinInAllQueryScopes(condition,
                    "EXISTS\\( SELECT VALUE j[12] FROM j[12] IN \\$alias\\[\"tags\"\\]"
                            + " WHERE +NOT\\(.*j[12]\\[\"name\"\\] = @param000_tags__name",
                    List.of(new CosmosSqlParameter("@param000_tags__name", "Java")), "tags", "categories");
            assertThat(condition.joinCondText).containsOnlyKeys("tags");
            assertThat(condition.joinCondText.get("tags")).allSatisfy(
                    predicate -> assertThat(predicate).contains("NOT(", "c[\"tags\"][\"name\"]"));
        }
    }

    /** Verifies the same predicate in a find query and on both sides of GROUP BY. */
    private static void assertNegatedJoinInAllQueryScopes(Condition condition, String predicatePattern,
                                                          List<CosmosSqlParameter> params, String... groupBy) {
        var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy(groupBy);
        var ordinary = condition.toQuerySpec();
        var before = condition.toQuerySpecForAggregate(aggregate);
        var after = Condition.filter().toQuerySpecForAggregate(aggregate.conditionAfterAggregate(condition));
        assertThat(ordinary.getQueryText()).containsPattern(predicatePattern.replace("\\$alias", "c"));
        assertThat(before.getQueryText()).containsPattern(predicatePattern.replace("\\$alias", "c"));
        assertThat(after.getQueryText()).containsPattern(predicatePattern.replace("\\$alias", "agg"));
        for (var spec : List.of(ordinary, before, after)) {
            assertThat(spec.getParameters()).containsExactlyElementsOf(params);
            assertThat(spec.getQueryText()).doesNotContainPattern(" IN j\\d+(?=\\s|\\))");
        }
    }

    @Test
    void aggregate_elem_match_should_use_outer_and_element_aliases() {
        var values = List.of("Java", "Python");
        var after = Condition.filter(SubConditionType.ELEM_MATCH, Map.of("tags.name", values))
                .join(Set.of("tags"));
        var spec = Condition.filter().toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS counts").groupBy("tags").conditionAfterAggregate(after));

        assertThat(spec.getQueryText())
                .contains("FROM j1 IN agg[\"tags\"]", "ARRAY_CONTAINS(@param000_tags__name, j1[\"name\"])")
                .doesNotContain("FROM j1 IN c[\"tags\"]", "agg[\"tags\"][\"name\"]");
        assertThat(spec.getParameters()).containsExactly(new CosmosSqlParameter("@param000_tags__name", values));
    }

    @Test
    void aggregate_empty_list_filter_should_remain_false_without_parameters() {
        var spec = Condition.filter().toQuerySpecForAggregate(
                Aggregate.function("COUNT(1) AS counts").groupBy("id")
                        .conditionAfterAggregate(Condition.filter("id", List.of())));

        assertThat(spec.getQueryText()).isEqualTo(
                "SELECT * FROM (SELECT COUNT(1) AS counts, c[\"id\"] FROM c GROUP BY c[\"id\"]) agg"
                        + " WHERE (1=0) OFFSET 0 LIMIT 100");
        assertThat(spec.getParameters()).isEmpty();
    }

    @Test
    public void isTrueFalseCondition_should_work() {
        {
            //true condition
            assertThat(Condition.isTrueCondition(Condition.filter())).isFalse();
            assertThat(Condition.isTrueCondition(Condition.filter("q", "1"))).isFalse();
            assertThat(Condition.isTrueCondition(Condition.rawSql("c.id = 001"))).isFalse();
            assertThat(Condition.isTrueCondition(Condition.rawSql(Condition.COND_SQL_FALSE))).isFalse();
            assertThat(Condition.isTrueCondition(Condition.rawSql(Condition.COND_SQL_TRUE))).isTrue();

        }
        {
            //false condition
            assertThat(Condition.isFalseCondition(Condition.filter())).isFalse();
            assertThat(Condition.isFalseCondition(Condition.filter("q", "1"))).isFalse();
            assertThat(Condition.isFalseCondition(Condition.rawSql("c.id = 001"))).isFalse();
            assertThat(Condition.isFalseCondition(Condition.rawSql(Condition.COND_SQL_TRUE))).isFalse();
            assertThat(Condition.isFalseCondition(Condition.rawSql(Condition.COND_SQL_FALSE))).isTrue();

        }
    }

	@Test
	public void extractSubQueries_should_work() {

        assertThat(Condition.extractSubQueries(null)).hasSize(0);

        assertThat(Condition.extractSubQueries(Lists.newArrayList(null, null))).hasSize(0);

        {
            var subQueries = Condition.extractSubQueries(Condition.filter("a", "b"));
            assertThat(subQueries).hasSize(1);
            assertThat(subQueries.get(0).filter).containsEntry("a", "b");
        }
        {
            // using conditions
            var subQueries = Condition.extractSubQueries(List.of(Condition.filter("c", "d")));
            assertThat(subQueries).hasSize(1);
            assertThat(subQueries.get(0).filter).containsEntry("c", "d");
        }
        {
            // using maps
            var subQueries = Condition.extractSubQueries(List.of(Map.of("c", "d")));
            assertThat(subQueries).hasSize(1);
            assertThat(subQueries.get(0).filter).containsEntry("c", "d");
        }
        {
            // using conditions with a raw filter
            var subQueries = Condition.extractSubQueries(List.of(Condition.filter("e", "f"), Condition.trueCondition()));
            assertThat(subQueries).hasSize(2);
            assertThat(subQueries.get(0).filter).containsEntry("e", "f");
            assertThat(Condition.isTrueCondition(subQueries.get(1))).isTrue();
        }
        {
            // using conditions combined with a map and a raw filter
            var subQueries = Condition.extractSubQueries(List.of(Map.of("e", "f"), Condition.trueCondition()));
            assertThat(subQueries).hasSize(2);
            assertThat(subQueries.get(0).filter).containsEntry("e", "f");
            assertThat(Condition.isTrueCondition(subQueries.get(1))).isTrue();
        }

    }

	@Test
	public void copy_should_support_nested_conditions() {

        var cond = Condition.filter("id", "ID001", SubConditionType.OR, List.of(
                Condition.filter("name", "Tom"),
                Condition.filter("age >", "20")
        ));

        var copy = cond.copy();
        assertThat(copy.filter.get("id")).isEqualTo("ID001");
        var subCondObjs = copy.filter.get(SubConditionType.OR);
        assertThat(subCondObjs instanceof List<?>).isTrue();

        if (subCondObjs instanceof List<?>) {
            var list = (List<?>) subCondObjs;
            for (var subCondObj : list) {
                assertThat(subCondObj instanceof Condition).isTrue();
            }
        }
    }

	@Test
	public void copy_should_work() {

		{
			// normal case
			var skillSet = Set.of("java", "python");
			var original = Condition.filter("id", "ID001", "aaa-bbb.value IS_DEFINED", true, "int", 10, "skills ARRAY_CONTAINS_ANY", skillSet)
					.offset(40).limit(20).sort("id", "DESC").crossPartition(true).fields("id", "_ts")
                    .collate("en_US")
                    ;
			var copy = original.copy();

			assertThat(copy.filter.get("id")).isEqualTo("ID001");
			assertThat(copy.filter.get("int")).isEqualTo(10);
			assertThat(copy.filter.get("skills ARRAY_CONTAINS_ANY")).isEqualTo(new ArrayList<>(skillSet));
			assertThat(copy.filter.get("aaa-bbb.value IS_DEFINED")).isEqualTo(true);

			assertThat(copy.offset).isEqualTo(original.offset);
			assertThat(copy.limit).isEqualTo(original.limit);
			assertThat(copy.fields).isEqualTo(original.fields);
			assertThat(copy.sort).isEqualTo(original.sort);
			assertThat(copy.crossPartition).isEqualTo(original.crossPartition);
			assertThat(copy.returnAllSubArray).isEqualTo(original.returnAllSubArray);
			assertThat(copy.join).isEqualTo(original.join);
			assertThat(copy.collate).isEqualTo(original.collate);

			// deep copy, so change the copy won't affect the original
			copy.filter.put("copy", true);
			assertThat(original.filter).doesNotContainEntry("copy", true);

			copy.fields.clear();
			assertThat(original.fields).hasSize(2);
			assertThat(original.fields).contains("id", "_ts");

			copy.sort.set(0, "updatedAt");
			assertThat(original.sort.get(0)).isEqualTo("id");


		}
		{
			// for empty filter
			var original = Condition.filter();
			var copy = original.copy();

			// deep copy test
			copy.filter.put("id", "ID002");
			assertThat(original.filter).hasSize(0).doesNotContainEntry("id", "ID002");

			copy.fields.add("id");
			copy.fields.add("createdAt");
			assertThat(original.fields).isEmpty();

			copy.sort.add("_ts");
			copy.sort.add("DESC");

			assertThat(original.sort).isEmpty();

		}

	}

	@Test
	public void copy_should_preserve_field_references() {
        var field = Condition.key("memberId");
        var original = Condition.filter("name =", field);

        var copiedValue = original.copy().filter.get("name =");
        assertThat(copiedValue).isInstanceOf(FieldKey.class).isNotSameAs(field);
        var copiedField = (FieldKey) copiedValue;
        assertThat(copiedField.keyName).isEqualTo("memberId");

        copiedField.keyName = "id";
        assertThat(field.keyName).isEqualTo("memberId");
    }

    @Test
    void copy_should_preserve_field_references_inside_map_subconditions() {
        var field = Condition.key("memberId");
        var literal = Map.of("keyName", "memberId");
        var original = Condition.filter(SubConditionType.OR, List.of(
                Map.of(SubConditionType.AND, Map.of("name =", field, "metadata =", literal))));

        var copiedOr = (List<?>) original.copy().filter.get(SubConditionType.OR);
        var copiedAnd = (Map<?, ?>) ((Map<?, ?>) copiedOr.get(0)).get(SubConditionType.AND);
        var copiedValue = copiedAnd.get("name =");
        assertThat(copiedValue).isInstanceOf(FieldKey.class).isNotSameAs(field);
        assertThat(copiedAnd.get("metadata =")).isEqualTo(literal);

        var copiedField = (FieldKey) copiedValue;
        assertThat(copiedField.keyName).isEqualTo("memberId");
        copiedField.keyName = "id";
        assertThat(field.keyName).isEqualTo("memberId");
    }

	@Test
	public void copy_should_work_for_rawsql() {
		{
			//simple cond
			var original = Condition.trueCondition();
			var copy = original.copy();
			assertThat(copy).isNotNull();
			assertThat(copy.rawQuerySpec.getQueryText()).isEqualTo("1=1");
		}
		{
			//complex cond with sql parameters

			var param1 = new SqlParameter("@param01", "Tom");
			var param2 = new SqlParameter("@param02", 20);


			var original = Condition.rawSql("SELECT * from c WHERE c.name = @param01 AND c.age > @param02", new SqlParameterCollection(param1, param2));

			var copy = original.copy();
			assertThat(copy).isNotNull();
			assertThat(copy.rawQuerySpec.getQueryText()).isEqualTo("SELECT * from c WHERE c.name = @param01 AND c.age > @param02");

			var params = new ArrayList<>(copy.rawQuerySpec.getParameters());
			assertThat(params).hasSize(2);
			for (var param : params) {
				assertThat(param.getName()).startsWith("@param0");
				if (param.getName().endsWith("01")) {
                    assertThat(param.getValue()).isEqualTo("Tom");
				} else {
                    assertThat(param.getValue()).isEqualTo(20);
				}
			}
		}
	}

    public enum Status {
        enrolled, suspended, retired
    }

    @Test
    public void copy_should_work_for_enum() {

        var cond = Condition.filter("id", "ID001", "status", Status.enrolled);

        var copy = cond.copy();
        assertThat(copy.filter.get("id")).isEqualTo("ID001");
        assertThat(copy.filter.get("status")).isEqualTo(Status.enrolled);

    }

	@Test
	public void buildQuerySpec_should_work_for_is_defined() {

        var q = Condition.filter("id", "Hanks", //
                        "age IS_DEFINED", true) //
                .limit(20)
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"id\"] = @param000_id) AND (IS_DEFINED(c[\"age\"]) = @param001_age) OFFSET 0 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_id", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_age", true).toJson());
    }

	@Test
	public void negative_should_have_no_effect_for_a_whole_rawSql() {

		var q = Condition.rawSql("SELECT * FROM c WHERE \"tokyo\" IN c.cities OFFSET 0 LIMIT 20") //
				.not() // negative will have no effect for a whole rawSql
				.toQuerySpec();

		assertThat(q.getQueryText().trim()).isEqualTo(
				"SELECT * FROM c WHERE \"tokyo\" IN c.cities OFFSET 0 LIMIT 20");

	}

	@Test
    public void negative_should_have_effect_for_a_condition_rawSql() {

        var filterQuery = Condition.rawSql("\"tokyo\" IN c.cities") //
                .not() // negative will have no effect for a whole rawSql
                .generateFilterQuery("", Lists.newArrayList(), new AtomicInteger(), new AtomicInteger(), "c");

        assertThat(filterQuery.queryText.toString()).isEqualTo(
                " NOT(\"tokyo\" IN c.cities)");

    }

    @Test
    public void buildQuerySpec_should_work_for_IN_operator_followed_by_str() {

        var q = Condition.filter("fullName.last", "Hanks", //
                "id IN", "id001") //
                .sort("_ts", "DESC") //
                .offset(10) //
                .limit(20) //
                .toQuerySpec();

        assertThat(q.getQueryText().trim()).isEqualTo(
                "SELECT * FROM c WHERE (c[\"fullName\"][\"last\"] = @param000_fullName__last) AND (ARRAY_CONTAINS(@param001_id, c[\"id\"])) ORDER BY c[\"_ts\"] DESC OFFSET 10 LIMIT 20");

        var params = List.copyOf(q.getParameters());

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_fullName__last", "Hanks").toJson());
        assertThat(params.get(1).toJson()).isEqualTo(new CosmosSqlParameter("@param001_id", List.of("id001")).toJson());
    }

    @Test
    public void processNegativeQuery_should_work() {
        assertThat(Condition.processNegativeQuery(null, true)).isNull();
        assertThat(Condition.processNegativeQuery(null, false)).isNull();
        assertThat(Condition.processNegativeQuery("", true)).isEmpty();
        assertThat(Condition.processNegativeQuery("", false)).isEmpty();

        assertThat(Condition.processNegativeQuery("c.age >= 1", false)).isEqualTo("c.age >= 1");
        assertThat(Condition.processNegativeQuery("c.age >= 1", true)).isEqualTo(" NOT(c.age >= 1)");

	}

	@Test
	public void true_condition_in_subquery_should_work() {

        var cond1 = Condition.trueCondition();
        var cond2 = Condition.filter("id", "001");

        var cond = Condition.filter(SubConditionType.AND, List.of(cond1, cond2));

        var q = cond.toQuerySpec();

        assertThat(q.getQueryText()).isEqualTo("SELECT * FROM c WHERE (1=1 AND (c[\"id\"] = @param000_id)) OFFSET 0 LIMIT 100");

        var params = List.copyOf(q.getParameters());

        assertThat(params).hasSize(1);

        assertThat(params.get(0).toJson()).isEqualTo(new CosmosSqlParameter("@param000_id", "001").toJson());

    }

    @Test
    void typeCheckFunctionPattern_should_work() {
        assertThat(Condition.typeCheckFunctionPattern.asMatchPredicate().test("IS_NUMBER")).isTrue();
        assertThat(Condition.typeCheckFunctionPattern.asMatchPredicate().test("IS_DEFINED")).isTrue();
        assertThat(Condition.typeCheckFunctionPattern.asMatchPredicate().test("IS_PRIMITIVE")).isTrue();
        assertThat(Condition.typeCheckFunctionPattern.asMatchPredicate().test("IS_NOTEXIST")).isFalse();
    }

    @Test
    void getRawQuerySpecJson_should_work() {
        assertThat(Condition.filter().getRawQuerySpecJson()).isEqualTo(null);

        assertThat(Condition.falseCondition().getRawQuerySpecJson())
                .isEqualTo(JsonUtil.toJson(Condition.rawSql("1=0").rawQuerySpec));
        assertThat(Condition.trueCondition().getRawQuerySpecJson())
                .isEqualTo(JsonUtil.toJson(Condition.rawSql("1=1").rawQuerySpec));
    }

}
