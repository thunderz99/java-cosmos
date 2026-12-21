package io.github.thunderz99.cosmos.condition;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.google.common.collect.Maps;
import com.google.common.primitives.Primitives;
import com.microsoft.azure.documentdb.SqlParameterCollection;
import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import io.github.thunderz99.cosmos.dto.CosmosSqlQuerySpec;
import io.github.thunderz99.cosmos.util.Checker;
import io.github.thunderz99.cosmos.util.FieldNameUtil;
import io.github.thunderz99.cosmos.util.JsonUtil;
import io.github.thunderz99.cosmos.util.JoinUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Condition for find. (e.g. filter / sort / offset / limit)
 *
 * <p>
 * for details, @see <a href="https://github.com/thunderz99/java-cosmos#complex-queries">github README</a>
 * </p>
 */
public class Condition {

    private static Logger log = LoggerFactory.getLogger(Condition.class);

    /**
     * Default constructor
     */
    public Condition() {
    }

    /**
     * A constructor accepting a map as filter
     *
     * @param filter map as filter directly
     */
    public Condition(Map<String, Object> filter) {
        this.filter = filter;
    }

    public Map<String, Object> filter = new LinkedHashMap<>();

    public Set<String> join = new LinkedHashSet<>();

    public Map<String,List<String>> joinCondText =new HashMap<>();

    public boolean returnAllSubArray = true;
    public List<String> sort = List.of();

    /** Whether regular Cosmos DB queries use all sort fields instead of just the first. */
    public boolean allowCosmosDbMultiSort = false;

    public Set<String> fields = new LinkedHashSet<>();

    public int offset = 0;
    public int limit = 100;

    /**
     * when sort db records, what collate should be used. supported only by postgres
     * if not set, default to CosmosBuilder.withCollate values(which is "C" in default)
     *
     * <p>
     *     see docs/postgres-sort-order.md for details
     * </p>
     */
    public String collate;

    /**
     * whether this query is cross-partition or not (default to false). supported only by cosmosdb
     */
    public boolean crossPartition = false;

    /**
     * whether this query is a negative query. (default to false)
     * <p>
     * this field represents the NOT operator in cosmos db
     * </p>
     * <p>
     * attention. this field will have no effect when this condition is a complete rawSql
     * </p>
     */
    public boolean negative = false;

    /**
     * a raw query spec which can use raw sql
     */
    public CosmosSqlQuerySpec rawQuerySpec = null;

    public static final String COND_SQL_TRUE = "1=1";
    public static final String COND_SQL_FALSE = "1=0";

    /**
     * OperatorType for WHERE clause
     * <p>
     * {@code
     * BINARY_OPERATORの例：{@code =, !=, >, >=, <, <= }
     * BINARY_FUCTIONの例： STARTSWITH, ENDSWITH, CONTAINS, ARRAY_CONTAINS
     * }
     */
    public enum OperatorType {
        BINARY_OPERATOR, BINARY_FUNCTION
    }

    public static final String TYPE_CHECK_FUNCTIONS = "IS_ARRAY|IS_BOOL|IS_DEFINED|IS_NULL|IS_NUMBER|IS_OBJECT|IS_PRIMITIVE|IS_STRING";


    public static final Pattern simpleExpressionPattern = Pattern
            .compile("(.+)\\s(STARTSWITH|ENDSWITH|CONTAINS|ARRAY_CONTAINS|LIKE|IN|RegexMatch|" + TYPE_CHECK_FUNCTIONS + "|=|!=|<|<=|>|>=)\\s*$");

    public static final Pattern typeCheckFunctionPattern = Pattern
            .compile(TYPE_CHECK_FUNCTIONS);

    public static final Pattern subQueryExpressionPattern = Pattern
            .compile("(.+)\\s(ARRAY_CONTAINS_ANY|ARRAY_CONTAINS_ALL)\\s*(.*)$");

    /**
     * add filters
     *
     * <p>
     * for details, @see <a href="https://github.com/thunderz99/java-cosmos#complex-queries">github README</a>
     * </p>
     *
     * @param filters search filters using key / value pair.
     * @return condition
     */
    public static Condition filter(Object... filters) {

        Condition cond = new Condition();
        if (filters == null || filters.length == 0) {
            return cond;
        }

        Checker.check(filters.length % 2 == 0, "filters must be key/value pairs like: \"lastName\", \"Banks\"");

        for (int i = 0; i < filters.length; i++) {
            if (i % 2 == 0) {
                cond.filter.put(filters[i].toString(), filters[i + 1]);
            }
        }

        return cond;
    }

    /**
     * Replaces the sort order, e.g. {@code sort("lastName", "ASC", "id", "ASC")}.
     * Regular Cosmos DB queries use only the first pair by default.
     *
     * @param sorts alternating field names and directions (ASC or DESC)
     * @return this condition
     * @see #allowCosmosDbMultiSort(boolean)
     */
	public Condition sort(String... sorts) {

		if (sorts == null || sorts.length == 0) {
			return this;
		}

		Checker.check(sorts.length % 2 == 0, "orders must be field/order pairs like: \"_ts\", \"DESC\" ");

		this.sort = new ArrayList<>();
		for (int i = 0; i < sorts.length; i++) {
			if (i % 2 == 1) {
				Checker.check("ASC".equalsIgnoreCase(sorts[i]) || "DESC".equalsIgnoreCase(sorts[i]),
						String.format("Invalid order,expect: ASC / DESC, provided: %s", sorts[i]));
			}
			sort.add(sorts[i]);
		}

		return this;
	}

    /**
     * Enables multi-field ordering for regular Cosmos DB queries with a matching composite index.
     * This setting has no effect on aggregates, raw SQL, MongoDB or PostgreSQL.
     *
     * @param allowCosmosDbMultiSort true to use all sort fields, false to use only the first (default)
     * @return this condition
     */
    public Condition allowCosmosDbMultiSort(boolean allowCosmosDbMultiSort) {
        this.allowCosmosDbMultiSort = allowCosmosDbMultiSort;
        return this;
    }

	/**
	 * Set select fields. Default is "*". Overwrites previous fields
	 *
	 * {@code
	 * Condition.filter().fields("id", "name", "employeeCode");
	 * }
	 *
	 * @param fields select fields
	 * @return condition
	 */
	public Condition fields(String... fields) {

		if (fields == null || fields.length == 0) {
			return this;
		}

		this.fields = new LinkedHashSet<>(List.of(fields));
		return this;
	}

	/**
	 * set the offset
	 * @param offset offset
	 * @return condition
	 */
	public Condition offset(int offset) {
		this.offset = offset;
		return this;
	}

	/**
	 * set the limit
	 *
	 * @param limit limit
	 * @return condition
	 */
	public Condition limit(int limit) {
		this.limit = limit;
		return this;
	}

    /**
     * set the join
     *
     * @param join join set
     * @return condition
     */
    public Condition join(Set<String> join) {
        this.join = join;
        return this;
    }

    /**
     * If it is true, return all the result in the sub array.
     * This function works only when join is used.
     * @param returnAllSubArray default value is true
     * @return condition
     */
    public Condition returnAllSubArray(boolean returnAllSubArray) {
        this.returnAllSubArray = returnAllSubArray;
        return this;
    }

    /**
     * set whether is cross-partition query
     *
     * @param crossPartition whether a crossPartition query or not
     * @return condition
     */
    public Condition crossPartition(boolean crossPartition) {
        this.crossPartition = crossPartition;
        return this;
    }

    /**
     * set the collate for db sorts
     *
     * @param collate "C" or "en_US". default to CosmosBuilder.withCollate settings
     * @return condition
     */
    public Condition collate(String collate) {
        this.collate = collate;
        return this;
    }

    /**
     * set the query to a NOT query
     *
     * <p>
     * this is a toggle function. if you do twice not(), the result is the same as no not().
     * </p>
     *
     * @return condition
     */
    public Condition not() {
        this.negative = !this.negative;
        return this;
    }

    /**
     * Generate a query spec from condition.
     *
     * @return query spec which can be used in official DocumentClient
     */
    public CosmosSqlQuerySpec toQuerySpec() {
        // When rawSql is set, other filter / limit / offset / sort will be ignored.
        if (rawQuerySpec != null) {
            return rawQuerySpec;
        }

        var select = generateSelect();

        var initialText = String.format("SELECT %s FROM c", select);
        var initialParams = new ArrayList<CosmosSqlParameter>();
        var initialConditionIndex = new AtomicInteger(0);
        var initialParamIndex = new AtomicInteger(0);

        var filterQuery = generateFilterQuery(initialText, initialParams, initialConditionIndex, initialParamIndex, "c");

        var queryText = filterQuery.queryText;
        var params = filterQuery.params;

        // sort
        if (!CollectionUtils.isEmpty(sort) && sort.size() > 1) {
            var sortMap = new LinkedHashMap<String, String>();
            int sortSize = allowCosmosDbMultiSort ? sort.size() : 2;
            for (int i = 0; i < sortSize; i += 2) {
                sortMap.put(sort.get(i), sort.get(i + 1));
            }
            var sorts = sortMap.entrySet().stream()
                    .map(entry -> String.format(" %s %s", getFormattedKey(entry.getKey()), entry.getValue().toUpperCase()))
                    .collect(Collectors.joining(",", " ORDER BY", ""));

            queryText.append(sorts);
        }

        // offset and limit
        queryText.append(String.format(" OFFSET %d LIMIT %d", offset, limit));

        if(log.isInfoEnabled()) {
            log.info("queryText:{}", queryText);
        }

        return new CosmosSqlQuerySpec(queryText.toString(), params);

    }

    /**
     * Generate a query spec for count from condition.
     *
     * @return query spec which can be used in official DocumentClient
     */
    public CosmosSqlQuerySpec toQuerySpecForCount() {
        var agg = Aggregate.function("COUNT(1)");
        return toQuerySpecForAggregate(agg);
    }

    /**
     * Generate a query spec for aggregation
     *
     * @param aggregate
     * @return query spec that do aggregation
     */
    public CosmosSqlQuerySpec toQuerySpecForAggregate(Aggregate aggregate) {

        Checker.checkNotNull(aggregate, "aggregate");

        // When rawSql is set, other filter / limit / offset / sort / aggregate will be ignored.
        if (rawQuerySpec != null) {
            return rawQuerySpec;
        }

        var select = generateAggregateSelect(aggregate);

        var initialText = String.format("SELECT %s FROM c", select);
        var initialParams = new ArrayList<CosmosSqlParameter>();
        var initialConditionIndex = new AtomicInteger(0);
        var initialParamIndex = new AtomicInteger(0);

        var filterQuery = generateFilterQuery(initialText, initialParams, initialConditionIndex, initialParamIndex, "c");

        var queryText = filterQuery.queryText;
        var params = filterQuery.params;

        // group by
        if (CollectionUtils.isNotEmpty(aggregate.groupBy)) {
            var groupBy = aggregate.groupBy.stream().map(g -> getFormattedKey(g)).collect(Collectors.joining(", "));
            queryText.append(" GROUP BY ").append(groupBy);
        }

        // sort (inner sort will be ignored for aggregate)
        // no need to deal with

        // Inner offset / limit will be ignored for aggregate.
        // Please set them in condAfterAggregate to apply them after aggregation.

        // condition after aggregation
        FilterQuery filterQueryAgg = null;
        if (aggregate.condAfterAggregate != null) {

            // only works when groupBy is enabled
            if (CollectionUtils.isNotEmpty(aggregate.groupBy)) {

                var condAfter = aggregate.condAfterAggregate;
                // select

                //After GROUP BY, the WHERE / ORDER BY / LIMIT must be added as an outer query
                /** e.g
                 *  SELECT * FROM (SELECT COUNT(1) AS facetCount, c.status, c.createdBy FROM c
                 *  WHERE c._partition = "Accounts" AND c.name LIKE "%Tom%" GROUP BY c.status, c.createdBy) agg ORDER BY agg.status
                 */
                queryText.insert(0, "SELECT * FROM (");
                //use "agg" as outer select clause's collection alias
                queryText.append(") agg");

                // filter after agg

                var initialConditionIndexAgg = new AtomicInteger();

                filterQueryAgg = condAfter.generateFilterQuery(queryText.toString(), params, initialConditionIndexAgg,
                        initialParamIndex, "agg", Set.of(), true);

                // special logic for aggregate with cross-partition=true and sort is empty
                // We have to add a default sort to overcome a bug.
                // see https://social.msdn.microsoft.com/Forums/en-US/535c7e4a-f5cb-4aa3-90f5-39a2c8024191/group-by-fails-for-crosspartition-queries?forum=azurecosmosdb


                if (this.crossPartition && CollectionUtils.isEmpty(condAfter.sort)) {
                    // use the groupBy's first field to sort
                    condAfter.sort = new ArrayList<>();
                    condAfter.sort.add(aggregate.groupBy.stream().collect(Collectors.toList()).get(0));
                    condAfter.sort.add("ASC");
                }

                // sort after agg
                // Note that only field like "status" "name" can be sort after group by.
                // aggregation value like "count" cannot be used in sort after group by.
                if (!CollectionUtils.isEmpty(condAfter.sort) && condAfter.sort.size() > 1) {
                    var sortMap = new LinkedHashMap<String, String>();

                    for (int i = 0; i < condAfter.sort.size(); i++) {
                        if (i % 2 == 0) {
                            sortMap.put(condAfter.sort.get(i), condAfter.sort.get(i + 1));
                        }
                    }
                    var sorts = sortMap.entrySet().stream()
                            .map(entry -> String.format(" %s %s", getFormattedKey(entry.getKey(), "agg"), entry.getValue().toUpperCase()))
                            .collect(Collectors.joining(",", " ORDER BY", ""));

                    filterQueryAgg.queryText.append(sorts);
                }

                // offset and limit after agg
                filterQueryAgg.queryText.append(String.format(" OFFSET %d LIMIT %d", condAfter.offset, condAfter.limit));
            }

        }

        if (filterQueryAgg != null) {
            queryText = filterQueryAgg.queryText;
            params = filterQueryAgg.params;
        }

        if(log.isInfoEnabled()) {
            log.info("queryText:{}", queryText);
        }

        return new CosmosSqlQuerySpec(queryText.toString(), params);

    }

    /**
     * Generate a Cosmos DB query spec that aggregates multiple independent condition buckets.
     * Only this condition's filter and cross-partition execution option are relevant; paging,
     * sorting, and selected fields are intentionally ignored.
     *
     * @param aggregate multi-bucket aggregate request
     * @return query spec containing one conditional aggregate query
     */
    public CosmosSqlQuerySpec toQuerySpecForMultiBucketAggregate(MultiBucketAggregate aggregate) {
        MultiBucketAggregateValidator.validate(aggregate, this);

        var params = new ArrayList<CosmosSqlParameter>();
        var paramIndex = new AtomicInteger(0);
        var sharedPredicate = compileBarePredicate(this, params, paramIndex);
        var selectColumns = new ArrayList<String>();

        String formattedField = null;
        if (aggregate.function != BucketAggregateFunction.COUNT) {
            var normalizedField = MultiBucketAggregateValidator.normalizeField(aggregate.field);
            formattedField = getFormattedKey(FieldNameUtil.convertToDotFieldName(normalizedField));
        }

        for (var i = 0; i < aggregate.buckets.size(); i++) {
            var predicate = compileBarePredicate(aggregate.buckets.get(i).condition, params, paramIndex);
            if (StringUtils.isBlank(predicate)) {
                predicate = "true";
            }

            var alias = "b" + i;
            selectColumns.add("SUM((%s) ? 1 : 0) AS %s_matched".formatted(predicate, alias));
            if (aggregate.function != BucketAggregateFunction.COUNT) {
                var valuePredicate = "(%s) AND IS_NUMBER(%s)".formatted(predicate, formattedField);
                selectColumns.add("SUM((%s) ? 1 : 0) AS %s_value_count"
                        .formatted(valuePredicate, alias));
                selectColumns.add("%s((%s) ? %s : undefined) AS %s"
                        .formatted(aggregate.function, valuePredicate, formattedField, alias));
            }
        }

        var queryText = new StringBuilder("SELECT ")
                .append(String.join(", ", selectColumns))
                .append(" FROM c");
        if (StringUtils.isNotBlank(sharedPredicate)) {
            queryText.append(" WHERE ").append(sharedPredicate);
        }

        MultiBucketAggregateValidator.checkCompiledRequest(queryText.toString(), params);
        return new CosmosSqlQuerySpec(queryText.toString(), params);
    }

    private static String compileBarePredicate(Condition condition, List<CosmosSqlParameter> params,
                                               AtomicInteger paramIndex) {
        var conditionIndex = new AtomicInteger(0);
        var filterQuery = condition.generateFilterQuery("", params, conditionIndex, paramIndex, "c");
        return removeConnectPart(filterQuery.queryText.toString());
    }


    /**
     * filter parts
     *
     * @param selectPart  queryText
     * @param params      params
     * @param selectAlias source alias {@code c}, or {@code agg} for grouped results
     */
    FilterQuery generateFilterQuery(String selectPart, List<CosmosSqlParameter> params,
                                    AtomicInteger conditionIndex, AtomicInteger paramIndex, String selectAlias) {
        return generateFilterQuery(selectPart, params, conditionIndex, paramIndex, selectAlias, Set.of(),
                negative && requiresScopedNegativeJoins(Set.of(), new HashSet<>()));
    }

    /**
     * @param inheritedJoinPaths array paths visible from enclosing conditions
     * @param bindJoinedPredicates whether to bind JOIN paths in each predicate before combining them
     */
    private FilterQuery generateFilterQuery(String selectPart, List<CosmosSqlParameter> params,
                                            AtomicInteger conditionIndex, AtomicInteger paramIndex, String selectAlias,
                                            Set<String> inheritedJoinPaths, boolean bindJoinedPredicates) {
        // process raw sql
        if (this.rawQuerySpec != null) {
            conditionIndex.getAndIncrement();
            params.addAll(this.rawQuerySpec.getParameters());
            String rawQueryText = processNegativeQuery(this.rawQuerySpec.getQueryText(), this.negative);
            return new FilterQuery(rawQueryText,
                    params, conditionIndex, paramIndex);
        }

        // process filters

        var queryTexts = new ArrayList<String>();
        var joinPaths = visibleJoinPaths(inheritedJoinPaths);

        // filter parts
        var connectPart = getConnectPart(conditionIndex);

        for (var entry : this.filter.entrySet()) {

            if (StringUtils.isEmpty(entry.getKey())) {
                // ignore when key is empty
                continue;
            }

            var subFilterQueryToAdd = "";

            if (entry.getKey().startsWith(SubConditionType.AND)) {
                // sub query AND
                var subQueries = extractSubQueries(entry.getValue());
                subFilterQueryToAdd = generateFilterQuery4List(subQueries, "AND", params, conditionIndex,
                        paramIndex, selectAlias, joinPaths, bindJoinedPredicates);

            } else if (entry.getKey().startsWith(SubConditionType.OR)) {
                // sub query OR
                var subQueries = extractSubQueries(entry.getValue());
                subFilterQueryToAdd = generateFilterQuery4List(subQueries, "OR", params, conditionIndex,
                        paramIndex, selectAlias, joinPaths, bindJoinedPredicates);

            } else if (entry.getKey().startsWith(SubConditionType.NOT)) {
                // sub query NOT
                var subQueries = extractSubQueries(entry.getValue());
                if (CollectionUtils.isNotEmpty(subQueries)) {
                    var subQueryWithNot = Condition.filter(SubConditionType.AND, subQueries).not();
                    var bindBeforeNegation = subQueryWithNot.requiresScopedNegativeJoins(joinPaths, new HashSet<>());
                    var filterQueryWithNot = subQueryWithNot.generateFilterQuery("", params, conditionIndex,
                            paramIndex, selectAlias, bindBeforeNegation ? joinPaths : Set.of(),
                            bindJoinedPredicates || bindBeforeNegation);
                    subFilterQueryToAdd = " " + removeConnectPart(filterQueryWithNot.queryText.toString());

                    if (!bindBeforeNegation) {
                        // Preserve EXISTS(NOT(...)) for ordinary predicates on a single joined array.
                        if (!bindJoinedPredicates) {
                            saveOriginJoinCondition(subFilterQueryToAdd, selectAlias);
                        }
                        subFilterQueryToAdd = bindJoinedQueryText(subFilterQueryToAdd, paramIndex, selectAlias,
                                bindJoinedPredicates ? joinPaths : join);
                    }
                }
            } else if (entry.getKey().startsWith(SubConditionType.EXPRESSION)) {
                // support expression using combination of function and the basic operators
                // e.g.: Condition.filter("$EXPRESSION exp1", "c.age / 10 < ARRAY_LENGTH(c.skills)");

                if ((entry.getValue() instanceof String)) {
                    //only support expression write in string
                    var expressionStr = (String) entry.getValue();
                    if (StringUtils.isNotEmpty(expressionStr)) {
                        subFilterQueryToAdd = String.format(" (%s)", expressionStr);
                    }
                }

            } else if (entry.getKey().startsWith(SubConditionType.ELEM_MATCH)) {
                // support $ELEM_MATCH query
                // e.g.: Condition.filter("$ELEM_MATCH", Map.of("children.grade >", 5, "children.gender =" "female")).join(Set.of("children"));
                var elemMatchJoinPaths = bindJoinedPredicates ? joinPaths : join;
                if (CollectionUtils.isNotEmpty(elemMatchJoinPaths)
                        && entry.getValue() instanceof Map<?, ?> mapValue
                        && !mapValue.isEmpty()) {
                    var elemMatchExpression = new ElemMatchExpression((Map<String, Object>) entry.getValue(), this);
                    var spec = elemMatchExpression.toQuerySpec(paramIndex, selectAlias,
                            bindJoinedPredicates ? elemMatchJoinPaths : null);
                    subFilterQueryToAdd = spec.getQueryText();
                    params.addAll(spec.getParameters());
                }
            } else {
                // normal "key = value" expression
                var exp = parse(entry.getKey(), entry.getValue());
                CosmosSqlQuerySpec expQuerySpec;
                if (bindJoinedPredicates && !joinPaths.isEmpty() && exp instanceof OrExpressions orExpressions) {
                    expQuerySpec = orExpressions.toQuerySpec(paramIndex, selectAlias,
                            predicate -> bindJoinedQueryText(predicate, paramIndex, selectAlias, joinPaths));
                    subFilterQueryToAdd = expQuerySpec.getQueryText();
                } else {
                    expQuerySpec = exp.toQuerySpec(paramIndex, selectAlias);
                    subFilterQueryToAdd = expQuerySpec.getQueryText();
                    if (!bindJoinedPredicates) {
                        saveOriginJoinCondition(subFilterQueryToAdd, selectAlias);
                        subFilterQueryToAdd = toJoinQueryText(entry.getKey(), subFilterQueryToAdd, paramIndex, selectAlias);
                    } else {
                        // A subquery over a nested array still needs its parent element bound.
                        // The matcher leaves subqueries over the joined array itself intact.
                        subFilterQueryToAdd = bindJoinedQueryText(subFilterQueryToAdd, paramIndex, selectAlias, joinPaths);
                    }
                }
                params.addAll(expQuerySpec.getParameters());
            }

			if (StringUtils.isNotEmpty(subFilterQueryToAdd)) {
				queryTexts.add(subFilterQueryToAdd);
				conditionIndex.getAndIncrement();
			}
		}
        var queryText = String.join(" AND", queryTexts);

		queryText = processNegativeQuery(queryText, this.negative);

		//add WHERE part
        if (StringUtils.isNotBlank(queryText)) {
            queryText = connectPart + queryText;
        }

		//add SELECT part
		queryText = selectPart + queryText;

		return new FilterQuery(queryText, params, conditionIndex, paramIndex);
	}


    /**
     * Wraps a joined array predicate in an {@code EXISTS} subquery. The array
     * belongs to the enclosing query and its elements use a local alias.
     *
     * @param key                 the field name or nested predicate text
     * @param subFilterQueryToAdd the current query text
     * @param paramIndex          the next parameter index, used for the element alias
     * @param selectAlias         the enclosing source alias, such as {@code c} or {@code agg}
     * @return the translated query text
     */
    String toJoinQueryText(String key, String subFilterQueryToAdd, AtomicInteger paramIndex, String selectAlias) {
        for (String joinPart : this.join) {
            var arraySource = getFormattedKey(joinPart, selectAlias);
            if (referencesJoinPath(key, joinPart) || subFilterQueryToAdd.contains(arraySource)) {
                var elementAlias = "j" + paramIndex;
                var elementFilter = subFilterQueryToAdd.replace(arraySource, elementAlias);
                return wrapJoinQueryText(arraySource, elementAlias, elementFilter);
            }
        }

        return subFilterQueryToAdd;
    }

    /** Wraps an unbound array predicate in an EXISTS without rewriting existing subquery sources. */
    static String bindJoinedQueryText(String predicate, AtomicInteger paramIndex, String selectAlias,
                                      Set<String> joinPaths) {
        for (var joinPath : joinPaths) {
            var arraySource = getFormattedKey(joinPath, selectAlias);
            var references = JoinUtil.cosmosJoinReferencePattern(arraySource).matcher(predicate);
            if (references.find()) {
                var elementAlias = "j" + paramIndex;
                return wrapJoinQueryText(arraySource, elementAlias, references.replaceAll(elementAlias));
            }
        }
        return predicate;
    }

    private static String wrapJoinQueryText(String arraySource, String elementAlias, String elementFilter) {
        return String.format(" EXISTS( SELECT VALUE %s FROM %s IN %s WHERE %s)",
                elementAlias, elementAlias, arraySource, elementFilter);
    }

    /**
     * Saves the original predicate for the joined array in the current query scope.
     *
     * @param originJoinConditionText condition text
     * @param selectAlias             the enclosing source alias
     */
    void saveOriginJoinCondition(String originJoinConditionText, String selectAlias) {
        for (String joinPart : this.join) {
            var references = JoinUtil.cosmosJoinReferencePattern(getFormattedKey(joinPart, selectAlias));
            if (references.matcher(originJoinConditionText).find()) {
                joinCondText.computeIfAbsent(joinPart, ignored -> new ArrayList<>()).add(originJoinConditionText);
                break;
            }
        }
    }

    /** Adds locally declared JOIN paths without mutating either condition. */
    private Set<String> visibleJoinPaths(Set<String> inheritedJoinPaths) {
        if (CollectionUtils.isEmpty(join)) {
            return inheritedJoinPaths;
        }
        if (inheritedJoinPaths.isEmpty()) {
            return join;
        }
        var visible = new LinkedHashSet<>(join);
        visible.addAll(inheritedJoinPaths);
        return visible;
    }

    /**
     * ELEM_MATCH already quantifies over elements. Separate arrays also require their own EXISTS
     * predicates before NOT is applied. Keep element-level NOT for the existing single-array case.
     */
    private boolean requiresScopedNegativeJoins(Set<String> inheritedJoinPaths, Set<String> referencedJoinPaths) {
        if (rawQuerySpec != null) {
            return false;
        }
        var visiblePaths = visibleJoinPaths(inheritedJoinPaths);
        for (var entry : filter.entrySet()) {
            var key = entry.getKey();
            if (StringUtils.isEmpty(key) || key.startsWith(SubConditionType.EXPRESSION)) {
                continue;
            }
            if (key.startsWith(SubConditionType.AND) || key.startsWith(SubConditionType.OR)
                    || key.startsWith(SubConditionType.NOT)) {
                for (var child : extractSubQueries(entry.getValue())) {
                    if (child.requiresScopedNegativeJoins(visiblePaths, referencedJoinPaths)) {
                        return true;
                    }
                }
            } else if (key.startsWith(SubConditionType.ELEM_MATCH)) {
                if (entry.getValue() instanceof Map<?, ?> fields
                        && fields.keySet().stream().anyMatch(field -> field instanceof String name
                                && visiblePaths.stream().anyMatch(path -> name.startsWith(path + ".")))) {
                    return true;
                }
            } else if (!visiblePaths.isEmpty()) {
                var expression = parse(key, entry.getValue());
                if (expression instanceof SubQueryExpression subQuery
                        && !(SubQueryExpression.ARRAY_CONTAINS_ALL.equals(subQuery.operator)
                            && subQuery.value instanceof Collection<?> values && values.isEmpty())) {
                    // Only a nested source needs a parent JOIN. An empty ALL has no array source.
                    visiblePaths.stream().filter(path -> subQuery.joinKey.startsWith(path + "."))
                            .findFirst().ifPresent(referencedJoinPaths::add);
                }
                var predicates = expression instanceof OrExpressions or ? or.simpleExps
                        : expression instanceof SimpleExpression simple ? List.of(simple) : List.<SimpleExpression>of();
                for (var predicate : predicates) {
                    // Empty membership filters generate 1=0 and don't refer to an array in the SQL.
                    if (predicate.value instanceof Collection<?> values && values.isEmpty()
                            && !"=".equals(predicate.operator) && !"!=".equals(predicate.operator)) {
                        continue;
                    }
                    visiblePaths.stream()
                            .filter(path -> referencesJoinPath(predicate.key, path)
                                    || (predicate.value instanceof FieldKey field && referencesJoinPath(field.keyName, path)))
                            .findFirst().ifPresent(referencedJoinPaths::add);
                }
                if (referencedJoinPaths.size() > 1) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean referencesJoinPath(String field, String path) {
        return field != null && (field.equals(path) || field.startsWith(path + "."));
    }

	/**
	 * add negative NOT operator for queryText, if not empty
	 *
	 * @param queryText
	 * @param negative
	 * @return
	 */
	static String processNegativeQuery(String queryText, boolean negative) {
		return negative && StringUtils.isNotEmpty(queryText) ?
				" NOT(" + queryText + ")" : queryText;
	}

	/**
	 * extract subQueries for SUB_COND_AND / SUB_COND_OR 's filter value
	 *
	 * @param value
	 */
	static List<Condition> extractSubQueries(Object value) {
        if (value == null) {
            return List.of();
        }

        if (value instanceof Condition || value instanceof Map<?, ?>) {
            // single condition
            return List.of(extractSubQuery(value));
        } else if (value instanceof List<?>) {
            // multi condition
            var listValue = (List<Object>) value;
            return listValue.stream().map(v -> extractSubQuery(v)).filter(Objects::nonNull).collect(Collectors.toList());
        }

        return List.of();
    }

    /**
     * extract subQuery for SUB_COND_AND / SUB_COND_OR 's filter value, single condition only.
     *
     * @param value
     */
    static Condition extractSubQuery(Object value) {
        if (value == null) {
            return null;
        }

        if (value instanceof Condition) {
            // single condition
            return (Condition) value;
        } else if (value instanceof Map<?, ?> map) {
            // single condition in the form of map
            return fromSubConditionMap(map);
        } else if (value instanceof Collection<?>) {
            throw new IllegalArgumentException("Cannot convert input to a single condition. Ensure the input is a single value(not a collection)." + value);
        }
        throw new IllegalArgumentException("Invalid input. expect a condition or a map. " + value);
    }


    /**
     * Combines child predicates in the caller's query scope. Nested conditions
     * do not introduce a new source alias, including inside {@code $NOT}.
     *
     * @param conds          conditions
     * @param joiner         "AND", "OR"
     * @param params         sql params
     * @param conditionIndex increment index for conditions (for uniqueness of param names)
     * @param paramIndex     increment index for params (for uniqueness of param names)
     * @param selectAlias    alias inherited by every nested condition
     * @param joinPaths visible array paths
     * @param bindJoinedPredicates whether to bind JOIN paths before combining predicates
     * @return query text
     */
    String generateFilterQuery4List(List<Condition> conds, String joiner, List<CosmosSqlParameter> params,
                                   AtomicInteger conditionIndex, AtomicInteger paramIndex, String selectAlias,
                                   Set<String> joinPaths, boolean bindJoinedPredicates) {
        List<String> subTexts = new ArrayList<>();
        List<String> originSubTexts = new ArrayList<>();

        for (var subCond : conds) {
            var bindBeforeNegation = subCond.negative && subCond.requiresScopedNegativeJoins(joinPaths, new HashSet<>());
            var subFilterQuery = subCond.generateFilterQuery("", params, conditionIndex,
                    paramIndex, selectAlias, subCond.negative && !bindBeforeNegation ? Set.of() : joinPaths,
                    bindJoinedPredicates || bindBeforeNegation);

            var originSubText = removeConnectPart(subFilterQuery.queryText.toString());
            if (!bindJoinedPredicates) {
                originSubTexts.add(originSubText);
            }
            if (bindBeforeNegation || (bindJoinedPredicates && !subCond.negative)) {
                subTexts.add(originSubText);
            } else {
                subTexts.add(bindJoinedQueryText(originSubText, paramIndex, selectAlias,
                        bindJoinedPredicates ? joinPaths : join));
            }
            params = subFilterQuery.params;
            conditionIndex = subFilterQuery.conditionIndex;
            paramIndex = subFilterQuery.paramIndex;
        }

        var subFilterQuery = subTexts.stream().filter(t -> StringUtils.isNotBlank(t))
                .collect(Collectors.joining(" " + joiner + " ", " (", ")"));

        if (!bindJoinedPredicates) {
            var originSubFilterQuery = originSubTexts.stream().filter(t -> StringUtils.isNotBlank(t))
                    .collect(Collectors.joining(" " + joiner + " ", " (", ")"));
            saveOriginJoinCondition(StringUtils.removeStart(originSubFilterQuery, " ()"), selectAlias);
        }

        // remove empty sub queries
        return StringUtils.removeStart(subFilterQuery, " ()");
    }

	static String removeConnectPart(String subQueryText) {
		return StringUtils.removeStart(StringUtils.removeStart(subQueryText, " WHERE"), " AND").trim();
	}

	static String getConnectPart(AtomicInteger conditionIndex) {
		return conditionIndex.get() == 0 ? " WHERE" : " AND";
	}

	/**
	 * select parts generate.
	 *
	 * {@code
	 * e.g.
	 * "id", "age", "fullName.first" -> VALUE {"id":c.id, "age":c.age, "fullName": {"first": c.fullName.first}}
	 * }
	 *
	 * @return select sql
	 */
	String generateSelect() {
		if (CollectionUtils.isEmpty(this.fields)) {
			return "*";
		}
		return generateSelectByFields(this.fields);
	}

	/**
	 * Generate a select sql for input fields. Supports nested fields
	 *
	 * <p>
	 * {@code
	 * //e.g.
	 * //input: ["id", "contents.sheet-1.name", "contents.sheet-1.age", "contents.sheet-2.address"]
	 * //output: VALUE {"id":c.id, "contents":{"sheet-1": {"name": c["contents"]["sheet-1"]["name"],c["contents"]["sheet-1"]["age"] },"sheet-2":{"address": c["contents"]["sheet-2"]["address"]}}}
	 * }
	 *
	 * </p>
	 *
	 * @param fields
	 * @return
	 */
	static String generateSelectByFields(Set<String> fields) {

		Map<String, Object> fieldMap = Maps.newLinkedHashMap();

		for (var field : fields) {

			if (StringUtils.containsAny(field, "{", "}", ",", "\"", "'")) {
				throw new IllegalArgumentException("field cannot contain '{', '}', ',', '\"', \"'\", field: " + field);
			}
			// skip empty fields
			if (StringUtils.isEmpty(field)) {
				continue;
			}
			var parts = new ArrayDeque<String>();
			if (!field.contains(".")) {
				parts.add(field);
			} else {
				parts.addAll(List.of(field.split("\\.")));
			}

			fieldMap = addFieldToMap(fieldMap, parts, "c." + field);
		}

		var ret = JsonUtil.toJsonNoIndent(fieldMap);

		for (var field : fields) {
			ret = ret.replace("\"c." + field + "\"", getFormattedKey(field));
		}

		return "VALUE " + ret;
	}

	/**
	 * process and add a single field to the fieldMap
	 *
	 * @param fieldMap  global map object containing field struction map
	 * @param parts     parts consist of a field e.g: ["contents", "sheet-1", "name"]);
	 * @param fullField fieldName starts with collection. e.g: c.contents.sheet-1.name
	 */
	static Map<String, Object> addFieldToMap(Map<String, Object> fieldMap, ArrayDeque<String> parts, String fullField) {

		if (CollectionUtils.isEmpty(parts) || StringUtils.isEmpty(fullField)) {
			return fieldMap;
		}

		if (parts.size() == 1) {
			fieldMap.put(parts.pop(), fullField);
			return fieldMap;
		}

		var part = parts.pop();

		// process the part which has size >= 2
		var value = fieldMap.get(part);
		Map<String, Object> subMap = null;
		if (value == null) {
			subMap = new LinkedHashMap<String, Object>();
			fieldMap.put(part, subMap);
		} else if (value instanceof String) {
			// do nothing is already a String type, which means an end to the part.
			return fieldMap;
		} else if (value instanceof Map<?, ?>) {
			subMap = (Map<String, Object>) value;
		}

		// recursively process remaining parts
		subMap = addFieldToMap(subMap, parts, fullField);
		fieldMap.put(part, subMap);

		return fieldMap;
	}

	/**
	 * generate select parts for aggregate
	 *
	 * @param aggregate
	 * @return
	 */
	static String generateAggregateSelect(Aggregate aggregate) {

		if (aggregate == null) {
			throw new IllegalArgumentException("aggregate and function cannot be empty");
		}

		var select = new ArrayList<String>();

		if (StringUtils.isNotEmpty(aggregate.function)) {
			select.add(aggregate.function);
		}

		if (CollectionUtils.isNotEmpty(aggregate.groupBy)) {
			select.addAll(aggregate.groupBy.stream().map(f -> getFormattedKey(f)).filter(Objects::nonNull).collect(Collectors.toList()));
		}

		if (select.isEmpty()) {
			throw new IllegalArgumentException("aggregate and function cannot both be empty");
		}

		return select.stream().collect(Collectors.joining(", "));
	}


	@Override
	public String toString() {
		return JsonUtil.toJson(this);
	}

	/**
	 * parse key and value to generate a valid expression
	 * @param key filter's key
	 * @param value filter's value
	 * @return expression for WHERE clause
	 */
	public static Expression parse(String key, Object value) {

        //simple expression
        var simpleMatcher = simpleExpressionPattern.matcher(key);
        if (simpleMatcher.find()) {
            if (key.contains(" OR ")) {
                return new OrExpressions(simpleMatcher.group(1), value, simpleMatcher.group(2));
            } else {
                return new SimpleExpression(simpleMatcher.group(1), value, simpleMatcher.group(2));
            }
        }

        //subquery expression
        var subqueryMatcher = subQueryExpressionPattern.matcher(key);

        if (subqueryMatcher.find()) {
            return new SubQueryExpression(subqueryMatcher.group(1), subqueryMatcher.group(3), value, subqueryMatcher.group(2));
        }

        //default key / value expression
        if (key.contains(" OR ")) {
            return new OrExpressions(key, value);
        } else {
            return new SimpleExpression(key, value);
        }
    }

    /**
     * parse key and value to generate a simple expression (key = value)
     *
     * @param key   filter's key
     * @param value filter's value
     * @return expression for WHERE clause
     */
    public static SimpleExpression toSimpleExpression(String key, Object value) {
        var exp = new SimpleExpression();
        exp.key = key;
        exp.value = value;
        return exp;
    }


    /**
     * Use raw sql and params to do custom complex queries. When rawSql is set,
     * other filter / limit / offset / sort will be ignored.
     *
     * @param queryText sql raw queryText
     * @param params    params used in sql
     * @return condition
     */
    public static Condition rawSql(String queryText, SqlParameterCollection params) {
        var cond = new Condition();
        cond.rawQuerySpec = new CosmosSqlQuerySpec(queryText, params);
        return cond;
    }

    /**
     * Use raw sql to do custom complex queries. When rawSql is set, other filter /
     * limit / offset / sort will be ignored.
     *
     * @param queryText sql raw queryText
     * @return condition
     */
    public static Condition rawSql(String queryText) {
        var cond = new Condition();
        cond.rawQuerySpec = new CosmosSqlQuerySpec(queryText);
        return cond;
    }

    /**
     * Instead of c.key, return c["key"] or c["key1"]["key2"] for query. In order for cosmosdb reserved words
     *
     * @param key filter's key
     * @return formatted filter's key c["key1"]["key2"]
     */
    public static String getFormattedKey(String key) {
        return getFormattedKey(key, "c");
    }

    /**
     * Instead of c.key, return c["key"] or c["key1"]["key2"] for query. In order for cosmosdb reserved words
     *
     * @param key filter's key
     * @param
     * @return formatted filter's key c["key1"]["key2"]
     */
    static String getFormattedKey(String key, String collectionAlias) {
        Checker.checkNotBlank(collectionAlias, "collectionAlias");

        if (StringUtils.isEmpty(key)) {
            return collectionAlias;
        }

        var parts = key.split("\\.");
        var sb = new StringBuilder();
        sb.append(collectionAlias);
        for (var part : List.of(parts)) {
            sb.append("[\"" + part + "\"]");
        }
        return sb.toString();
    }

	/**
	 * cond always true
	 *
	 * @return trueCondition
	 */
	public static Condition trueCondition() {
		return Condition.rawSql(COND_SQL_TRUE);
	}

	/**
	 * cond always false
	 *
	 * @return falseCondition
	 */
	public static Condition falseCondition() {
		return Condition.rawSql(COND_SQL_FALSE);
	}

	/**
	 * make a deep copy condition
	 *
	 * @return copy of condition
	 */
	public Condition copy() {

        var cond = new Condition();
        cond.filter = copyFilter(this.filter);

        cond.offset = this.offset;
        cond.limit = this.limit;
        cond.sort = new ArrayList<>(this.sort);
        cond.allowCosmosDbMultiSort = this.allowCosmosDbMultiSort;
        cond.fields = new LinkedHashSet<>(this.fields);
        cond.crossPartition = this.crossPartition;
        cond.negative = this.negative;
        cond.join = this.join;
        cond.returnAllSubArray = this.returnAllSubArray;
        cond.collate = this.collate;

        if (this.rawQuerySpec != null) {
            cond.rawQuerySpec = this.rawQuerySpec.copy();
        }

        return cond;
    }

	Map<String, Object> copyFilter(Map<String, Object> filter) {

		if (filter == null) {
			return filter;
		}
		
		var ret = new LinkedHashMap<String, Object>();
		for (var entry : filter.entrySet()) {
			var key = entry.getKey();
			var value = entry.getValue();
			ret.put(key, isLogicalSubCondition(key) ? copySubConditionValue(value) : copyValue(value));
		}

		return ret;
	}

    /** Build a condition from a filter map while retaining typed field references. */
    public static Condition fromSubConditionMap(Map<?, ?> filter) {
        return new Condition(copySubConditionMap(filter));
    }

    static boolean isLogicalSubCondition(String key) {
        return StringUtils.startsWithAny(key, SubConditionType.AND, SubConditionType.OR, SubConditionType.NOT);
    }

    /** Copy logical subconditions without treating their filter maps as literal JSON objects. */
    static Object copySubConditionValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            return copySubConditionMap(map);
        }
        if (value instanceof Collection<?> children) {
            return children.stream().map(Condition::copySubConditionValue).collect(Collectors.toList());
        }
        return copyValue(value);
    }

    /** Keep the existing JSON conversion for literal values, and restore typed query operands. */
    static Map<String, Object> copySubConditionMap(Map<?, ?> filter) {
        var copy = JsonUtil.toMap(filter);
        restoreSubConditionValues(filter, copy);
        return copy;
    }

    /** Restore field references only at filter entries, including those in nested logical conditions. */
    static void restoreSubConditionValues(Map<?, ?> original, Map<String, Object> copy) {
        original.forEach((key, value) -> {
            if (key instanceof String name) {
                if (value instanceof FieldKey) {
                    copy.put(name, copyValue(value));
                } else if (isLogicalSubCondition(name)) {
                    copy.computeIfPresent(name, (ignored, converted) -> restoreSubConditionValue(value, converted));
                }
            }
        });
    }

    /** Restore typed values within a subcondition that has already been converted by Jackson. */
    static Object restoreSubConditionValue(Object original, Object copy) {
        if (original instanceof Condition condition) {
            return condition.copy();
        }
        if (original instanceof Map<?, ?> map && copy instanceof Map<?, ?>) {
            @SuppressWarnings("unchecked")
            var copiedMap = (Map<String, Object>) copy;
            restoreSubConditionValues(map, copiedMap);
        } else if (original instanceof Collection<?> children && copy instanceof List<?> copiedChildren) {
            var restored = new ArrayList<>(copiedChildren.size());
            var originals = children.iterator();
            for (var copiedChild : copiedChildren) {
                restored.add(restoreSubConditionValue(originals.next(), copiedChild));
            }
            return restored;
        }
        return copy;
    }

	/**
	 * deep copy the value according to value's class
	 *
	 * @param value
	 * @return copied value
	 */
	static Object copyValue(Object value) {

		if (value == null) {
			return value;
		}

		// if value is a condition, copy the nested condition
		if (value instanceof Condition) {
			return ((Condition) value).copy();
		}

        // Preserve the field reference when copying a condition for SQL generation.
        if (value instanceof FieldKey fieldKey) {
            return new FieldKey(fieldKey.keyName);
        }

		// if value is a collection
		if (value instanceof Collection<?>) {
			var coll = (Collection<?>) value;
			return coll.stream().map(Condition::copyValue).collect(Collectors.toList());
		}

        // primitive type
        if (value instanceof String || Primitives.isWrapperType(value.getClass()) || value.getClass().isPrimitive() || value.getClass().isEnum()) {
            return value;
        }

        return JsonUtil.toMap(value);

    }

    /**
     * fix enum exception in documentdb sdk
     *
     * @param key   key of param
     * @param value value of param (enum will automatically convert to string by .name())
     * @return a SqlParameter instance created
     */
    public static CosmosSqlParameter createSqlParameter(String key, Object value) {
        if (value instanceof Enum<?>) {
            value = ((Enum<?>) value).name();
        }

        return new CosmosSqlParameter(key, value);

    }

    /**
     * judge whether the condition is a trueCondition
     *
     * @param cond condition to judge
     * @return true/false
     */
    public static boolean isTrueCondition(Condition cond) {
        return cond.rawQuerySpec != null && COND_SQL_TRUE.equals(cond.rawQuerySpec.getQueryText());
    }

    /**
     * judge whether the condition is a falseCondition
     *
     * @param cond condition to judge
     * @return true/false
     */
    public static boolean isFalseCondition(Condition cond) {
        return cond.rawQuerySpec != null && COND_SQL_FALSE.equals(cond.rawQuerySpec.getQueryText());
    }

    /**
     * A getter in order to serialize rawQuerySpec to json string
     *
     * <p>
     * if rawQuerySpec is null, returns null
     * </p>
     *
     * @return a json string representing rawQuerySpec
     */
    public String getRawQuerySpecJson() {
        if (rawQuerySpec == null) {
            return null;
        }
        return JsonUtil.toJson(this.rawQuerySpec);
    }

    /**
     * Return a FieldKey obj representing a keyName in json documents of db
     *
     * @param keyName
     * @return fieldKey obj
     */
    public static FieldKey key(String keyName) {
        return new FieldKey(keyName);
    }


}
