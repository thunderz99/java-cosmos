package io.github.thunderz99.cosmos;

import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.github.thunderz99.cosmos.condition.Aggregate;
import io.github.thunderz99.cosmos.condition.Condition;
import io.github.thunderz99.cosmos.util.JsonUtil;

import static io.github.thunderz99.cosmos.condition.SubConditionType.AND;
import static io.github.thunderz99.cosmos.condition.SubConditionType.OR;
import static org.assertj.core.api.Assertions.assertThat;

/** Shared post-aggregation field comparison scenarios for Cosmos DB and MongoDB. */
public final class AggregateFieldComparisonTestSupport {

    private AggregateFieldComparisonTestSupport() {
    }

    public static void assertGroupKeyComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = "AggregateFieldComparison";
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
        var nullMemberId = JsonNodeFactory.instance.objectNode().put("id", "nullMemberId").put("name", "null")
                .putNull("memberId");
        assertThat(db.create(coll, nullMemberId, partition).toMap()).containsEntry("memberId", null);

        var historyOff = Aggregate.function("COUNT(1) AS counts").groupBy("id", "name")
                .conditionAfterAggregate(Condition.filter("name =", Condition.key("id")));
        assertThat(db.aggregate(coll, historyOff, partition).toMap())
                .containsExactly(Map.of("id", "match", "name", "match", "counts", 1));

        var historyOn = Aggregate.function("COUNT(1) AS counts").groupBy("memberId", "name");
        var comparisons = List.of(
                Condition.filter("name =", Condition.key("memberId")),
                Condition.filter("memberId =", Condition.key("name")),
                Condition.filter("counts OR name =", Condition.key("memberId")),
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
    }

    public static void assertGroupKeyComparisonsWithArrayJoin(CosmosDatabase db, String coll) throws Exception {
        var partition = "AggregateFieldComparisonJoin";
        var matchingTags = List.of(Map.of("code", "keep"));
        db.create(coll, Map.of("id", "match", "name", "match", "memberId", "match", "tags", matchingTags), partition);
        db.create(coll, Map.of("id", "joinMismatch", "name", "skip", "memberId", "skip",
                "tags", List.of(Map.of("code", "skip"))), partition);
        db.create(coll, Map.of("id", "fieldMismatch", "name", "other", "memberId", "different",
                "tags", matchingTags), partition);

        var aggregate = Aggregate.function("COUNT(1) AS counts").groupBy("name", "memberId", "tags");
        var comparisons = List.of(
                Condition.filter("tags.code =", "keep", "name =", Condition.key("memberId")),
                Condition.filter("tags.code =", "keep", "memberId =", Condition.key("name")));
        for (var comparison : comparisons) {
            aggregate.conditionAfterAggregate(comparison.join(Set.of("tags")));
            assertThat(db.aggregate(coll, aggregate, partition).toMap()).map(JsonUtil::toMap)
                    .containsExactly(Map.of("name", "match", "memberId", "match", "tags", matchingTags, "counts", 1));
        }
    }

    public static void assertProjectedFieldComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = "AggregateFieldComparisonProjection";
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
                    .containsExactly(Map.of("id", "match", "memberId", label, "comparisonLabel", label,
                            "label", label, "minLabel", label));
        }
    }

    public static void assertIdExtremaComparisons(CosmosDatabase db, String coll) throws Exception {
        var partition = "AggregateFieldComparisonExtrema";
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
