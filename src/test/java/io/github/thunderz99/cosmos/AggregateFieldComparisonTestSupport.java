package io.github.thunderz99.cosmos;

import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.thunderz99.cosmos.condition.Aggregate;
import io.github.thunderz99.cosmos.condition.Condition;
import io.github.thunderz99.cosmos.util.JsonUtil;
import io.github.thunderz99.cosmos.v4.PatchOperations;

import static io.github.thunderz99.cosmos.condition.SubConditionType.AND;
import static io.github.thunderz99.cosmos.condition.SubConditionType.OR;
import static org.assertj.core.api.Assertions.assertThat;

/** Shared post-aggregation field comparison scenarios for Cosmos DB, PostgreSQL and MongoDB. */
public final class AggregateFieldComparisonTestSupport {

    private static final String GROUP_KEYS = "AggregateFieldComparison";
    private static final String ARRAY_JOIN = "AggregateFieldComparisonJoin";
    private static final String REGEX = "AggregateFieldComparisonRegex";
    private static final String PROJECTION = "AggregateFieldComparisonProjection";
    private static final String EXTREMA = "AggregateFieldComparisonExtrema";
    public static final List<String> PARTITIONS = List.of(GROUP_KEYS, ARRAY_JOIN, REGEX, PROJECTION, EXTREMA);

    private AggregateFieldComparisonTestSupport() {
    }

    public static void assertGroupKeyComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = GROUP_KEYS;
        var documents = List.of(
                Map.of("id", "match", "name", "match", "memberId", "match"),
                Map.of("id", "mismatch", "name", "different", "memberId", "mismatch"),
                Map.of("id", "missingMemberId", "name", "missing"),
                Map.of("id", "missingName", "memberId", "missing"),
                Map.of("id", "number", "name", "123", "memberId", 123),
                Map.of("id", "boolean", "name", "true", "memberId", true),
                Map.of("id", "array", "name", "[\"A\"]", "memberId", List.of("A")),
                Map.of("id", "object", "name", "{\"a\":1}", "memberId", Map.of("a", 1)));
        for (var document : documents) {
            db.create(coll, document, partition);
        }
        db.create(coll, Map.of("id", "nullMemberId", "name", "null"), partition);
        setNullMemberId(db, coll, "nullMemberId", partition);
        assertThat(db.read(coll, "missingMemberId", partition).toMap()).doesNotContainKey("memberId");

        var historyOff = Aggregate.function("COUNT(1) AS counts").groupBy("id", "name")
                .conditionAfterAggregate(Condition.filter("name =", Condition.key("id")));
        assertThat(db.aggregate(coll, historyOff, partition).toMap())
                .containsExactly(Map.of("id", "match", "name", "match", "counts", 1));

        var historyOn = Aggregate.function("COUNT(1) AS counts").groupBy("memberId", "name");
        var comparisons = List.of(
                Condition.filter("name =", Condition.key("memberId")),
                Condition.filter("memberId =", Condition.key("name")),
                Condition.filter(OR, List.of(Map.of("name =", Condition.key("memberId")))),
                Condition.filter(AND, Map.of(OR, List.of(Map.of("memberId =", Condition.key("name"))))).copy());
        for (var comparison : comparisons) {
            assertThat(db.aggregate(coll, historyOn.conditionAfterAggregate(comparison), partition).toMap())
                    .as("post-aggregate filter %s", comparison.filter)
                    .containsExactly(Map.of("memberId", "match", "name", "match", "counts", 1));
        }

        // Compare only strings for inequality because mixed-type inequality depends on the database.
        var stringDocuments = Condition.filter("id", List.of("match", "mismatch"));
        historyOn.conditionAfterAggregate(Condition.filter("name !=", Condition.key("memberId"), "counts", 1));
        assertThat(db.aggregate(coll, historyOn, stringDocuments, partition).toMap())
                .containsExactly(Map.of("memberId", "mismatch", "name", "different", "counts", 1));

        var byId = Aggregate.function("COUNT(1) AS counts").groupBy("id", "memberId", "name")
                .conditionAfterAggregate(Condition.filter("name OR id =", Condition.key("memberId")));
        assertThat(db.aggregate(coll, byId, stringDocuments, partition).toMap()).containsExactlyInAnyOrder(
                Map.of("id", "match", "memberId", "match", "name", "match", "counts", 1),
                Map.of("id", "mismatch", "memberId", "mismatch", "name", "different", "counts", 1));
    }

    public static void assertGroupKeyComparisonsWithArrayJoin(CosmosDatabase db, String coll) throws Exception {
        var partition = ARRAY_JOIN;
        var matchingTags = List.of(Map.of("code", "keep"));
        var match = Map.of("name", "match", "tagsLabel", "match", "tags", matchingTags, "counts", 1);
        db.create(coll, Map.of("id", "match", "name", "match", "tagsLabel", "match", "tags", matchingTags), partition);
        db.create(coll, Map.of("id", "joinMismatch", "name", "skip", "tagsLabel", "skip",
                "tags", List.of(Map.of("code", "skip"))), partition);
        db.create(coll, Map.of("id", "fieldMismatch", "name", "other", "tagsLabel", "different",
                "tags", matchingTags), partition);
        db.create(coll, Map.of("id", "emptyTags", "name", "empty", "tagsLabel", "empty", "tags", List.of()), partition);

        var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy("name", "tagsLabel", "tags");
        var joined = List.of(
                Condition.filter("tags.code =", "keep", "name =", Condition.key("tagsLabel")),
                Condition.filter("tags.code =", "keep", "tagsLabel =", Condition.key("name")));
        for (var comparison : joined) {
            aggregate.conditionAfterAggregate(comparison.join(Set.of("tags")));
            assertThat(db.aggregate(coll, aggregate, partition).toMap()).map(JsonUtil::toMap)
                    .containsExactly(match);
        }

        // Declaring a JOIN must not make an outer field comparison depend on an array element.
        aggregate.conditionAfterAggregate(Condition.filter("tagsLabel =", Condition.key("name")).join(Set.of("tags")));
        assertThat(db.aggregate(coll, aggregate, Condition.filter("id", List.of("match", "fieldMismatch", "emptyTags")),
                partition).toMap()).map(JsonUtil::toMap)
                .containsExactlyInAnyOrder(match, Map.of("name", "empty", "tagsLabel", "empty", "tags", List.of(), "counts", 1));
    }

    public static void assertRegexFieldComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = REGEX;
        db.create(coll, Map.of("id", "match", "name", "match", "memberId", "^match$", "title", "match"), partition);
        db.create(coll, Map.of("id", "mismatch", "name", "other", "memberId", "^match$", "title", "other"), partition);
        db.create(coll, Map.of("id", "number", "name", "123", "memberId", 123, "title", "123"), partition);
        db.create(coll, Map.of("id", "missing", "name", "null", "title", "null"), partition);
        db.create(coll, Map.of("id", "null", "name", "null", "title", "null"), partition);
        setNullMemberId(db, coll, "null", partition);

        var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy("name", "memberId", "title");
        var comparisons = List.of(
                Condition.filter("name RegexMatch", Condition.key("memberId")),
                Condition.filter("memberId RegexMatch", Condition.key("title")));
        for (var comparison : comparisons) {
            aggregate.conditionAfterAggregate(comparison);
            assertThat(db.aggregate(coll, aggregate, partition).toMap())
                    .as("post-aggregate filter %s", comparison.filter)
                    .containsExactly(Map.of("name", "match", "memberId", "^match$", "title", "match", "counts", 1));
        }
    }

    private static void setNullMemberId(CosmosDatabase db, String coll, String id, String partition) throws Exception {
        db.patch(coll, id, PatchOperations.create().set("/memberId", null), partition);
        assertThat(db.read(coll, id, partition).toMap()).containsEntry("memberId", null);
    }

    public static void assertProjectedFieldComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = PROJECTION;
        var label = "Quoted \"label\"";
        db.create(coll, Map.of("id", "match", "memberId", label, "comparisonLabel", label), partition);
        db.create(coll, Map.of("id", "mismatch", "memberId", "other", "comparisonLabel", label), partition);

        var aggregate = Aggregate.function("c.comparisonLabel AS label, MIN(c.comparisonLabel) AS minLabel")
                .groupBy("id", "memberId", "comparisonLabel");
        var comparisons = List.of(
                Condition.filter("label =", Condition.key("memberId")),
                Condition.filter("memberId =", Condition.key("minLabel")));
        for (var comparison : comparisons) {
            assertThat(db.aggregate(coll, aggregate.conditionAfterAggregate(comparison), partition).toMap())
                    .singleElement().satisfies(row -> assertThat(row)
                            .containsAllEntriesOf(Map.of("id", "match", "memberId", label, "label", label, "minLabel", label)));
        }
    }

    public static void assertIdExtremaComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = EXTREMA;
        db.create(coll, Map.of("id", "match", "memberId", "match"), partition);
        db.create(coll, Map.of("id", "mismatch", "memberId", "different"), partition);

        var aggregate = Aggregate.function("MIN(c.id) AS minId, MAX(c.id) AS maxId").groupBy("memberId");
        var comparisons = List.of(
                Condition.filter("minId =", Condition.key("memberId"), "memberId =", Condition.key("maxId")),
                Condition.filter("memberId =", Condition.key("minId"), "maxId =", Condition.key("memberId")));
        for (var comparison : comparisons) {
            assertThat(db.aggregate(coll, aggregate.conditionAfterAggregate(comparison), partition).toMap())
                    .containsExactly(Map.of("memberId", "match", "minId", "match", "maxId", "match"));
        }
    }
}
