package io.github.thunderz99.cosmos.impl.postgres.util;

import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.github.thunderz99.cosmos.condition.*;
import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import io.github.thunderz99.cosmos.dto.CosmosSqlQuerySpec;
import io.github.thunderz99.cosmos.impl.postgres.condition.*;
import io.github.thunderz99.cosmos.impl.postgres.dto.QueryContext;
import io.github.thunderz99.cosmos.util.AggregateUtil;
import io.github.thunderz99.cosmos.util.Checker;
import io.github.thunderz99.cosmos.util.FieldNameUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static io.github.thunderz99.cosmos.impl.postgres.util.PGSelectUtil.generateSelect;

/**
 * A util class to convert condition's filter/sort/limit/offset to bson filter/sort/limit/offset for mongo
 */
public class PGConditionUtil {

    private static final Logger log = LoggerFactory.getLogger(PGConditionUtil.class);

    /**
     * Generate a query spec for postgres from a Condition obj
     * @param coll
     * @param cond
     * @param partition
     * @return querySpec for postgres
     */
    public static CosmosSqlQuerySpec toQuerySpec(String coll, Condition cond, String partition) {

        // When rawSql is set, other filter / limit / offset / sort will be ignored.
        if (cond.rawQuerySpec != null) {
            return cond.rawQuerySpec;
        }

        var schema = TableUtil.checkAndNormalizeValidEntityName(coll);
        var table = TableUtil.checkAndNormalizeValidEntityName(partition);


        var initialText = String.format(" FROM %s.%s\n", schema, table);
        var initialParams = new ArrayList<CosmosSqlParameter>();
        var initialConditionIndex = new AtomicInteger(0);
        var initialParamIndex = new AtomicInteger(0);

        var queryContext = QueryContext.create();
        var filterQuery = generateFilterQuery(cond, initialText, initialParams, initialConditionIndex, initialParamIndex, queryContext);

        var queryText = filterQuery.queryText;
        var params = filterQuery.params;

        // select
        var select = generateSelect(cond, queryContext, params);
        queryText.insert(0, "SELECT %s\n".formatted(select.selectPart));

        // with clause for join and fields not empty
        if(StringUtils.isNotEmpty(select.withClause)){

            /**
             * withClause:
             *
             * WITH filtered_data AS MATERIALIZED (
             * %s
             * )
             * SELECT
             *   projectionPart
             * FROM filtered_data
             */

            var withClause = select.withClause.formatted(queryText);
            queryText = new StringBuilder(withClause);
        }

        // sort
        if (!CollectionUtils.isEmpty(cond.sort) && cond.sort.size() > 1) {
            var sorts = buildSorts(cond.sort, cond.collate);
            queryText.append("\n").append(sorts);
        }

        // offset and limit
        queryText.append(String.format(" OFFSET %d LIMIT %d", cond.offset, cond.limit));

        logPostgresQuery(queryText);
        return new CosmosSqlQuerySpec(queryText.toString(), params);

    }

    /**
     * Generate an aggregate query spec for postgres from a Condition obj
     *
     * @param coll
     * @param cond
     * @param aggregate
     * @param partition
     * @return querySpec for postgres
     */
    public static CosmosSqlQuerySpec toQuerySpec4Aggregate(String coll, Condition cond, Aggregate aggregate, String partition, QueryContext queryContext) {

        // When rawSql is set, other filter / limit / offset / sort will be ignored.
        if (cond.rawQuerySpec != null) {
            return cond.rawQuerySpec;
        }

        // we will modify the condition, so make a copy in order to avoid side effect
        cond = cond.copy();
        cond.returnAllSubArray = true;

        var schema = TableUtil.checkAndNormalizeValidEntityName(coll);
        var table = TableUtil.checkAndNormalizeValidEntityName(partition);

        queryContext.schemaName = schema;
        queryContext.tableName = table;

        // select
        var projection = generateAggregateSelect(aggregate, queryContext);

        var initialText = String.format("SELECT %s\n FROM %s.%s\n", projection.sql(), schema, table);
        var initialParams = new ArrayList<CosmosSqlParameter>();
        var initialConditionIndex = new AtomicInteger(0);
        var initialParamIndex = new AtomicInteger(0);

        var filterQuery = generateFilterQuery(cond, initialText, initialParams, initialConditionIndex, initialParamIndex, queryContext);

        var queryText = filterQuery.queryText;
        var params = filterQuery.params;

        // group by
        if (CollectionUtils.isNotEmpty(aggregate.groupBy)) {
            var groupBy = aggregate.groupBy.stream().map(g -> PGKeyUtil.getFormattedKey4AggregateUsingTextKeys(g, TableUtil.DATA)).collect(Collectors.joining(", "));
            queryText.append("\n GROUP BY ").append(groupBy);
        }

        // Apply Condition.sort to the aggregate result when no explicit post-aggregate condition is set.
        // Condition.offset / Condition.limit are still intentionally ignored for aggregate queries.
        if (!CollectionUtils.isEmpty(cond.sort) && cond.sort.size() > 1 && CollectionUtils.isNotEmpty(aggregate.groupBy)
                && aggregate.condAfterAggregate == null) {
            queryText.append(buildAggregateSorts(cond.sort));
        }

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
                 *  SELECT * FROM (
                 *    SELECT COUNT(1) AS facetCount, data->>'status' AS "status", data->>'createdBy' AS "createdBy"
                 *    FROM schema1.table1
                 *    WHERE data->>'name' LIKE "%Tom%" GROUP BY c.status, c.createdBy
                 *  ) agg
                 *  WHERE "createdBy" > "2021-01-01"
                 *  ORDER BY "status" ASC NULLS FIRST
                 *  OFFSET 0 LIMIT 100
                 */
                queryText.insert(0, "SELECT * FROM (");
                //use "agg" as outer select clause's collection alias
                queryText.append(") agg\n");

                // filter after agg

                var initialConditionIndexAgg = new AtomicInteger();

                var afterContext = QueryContext.create().afterAggregation(true);
                afterContext.jsonbAggregateAliases = projection.jsonbAliases();
                afterContext.textAggregateAliases = projection.textAliases();
                filterQueryAgg = PGConditionUtil.generateFilterQuery(condAfter, queryText.toString(), params, initialConditionIndexAgg, initialParamIndex,
                        afterContext);

                var sort = condAfter.sort;
                if (CollectionUtils.isEmpty(sort)) {
                    // Use the projected alias of the first group key for the default order.
                    var firstGroup = FieldNameUtil.convertToDotFieldName(aggregate.groupBy.iterator().next());
                    sort = List.of(projection.groupAliases().getOrDefault(firstGroup, firstGroup), "ASC");
                }
                filterQueryAgg.queryText.append(buildAggregateSorts(sort));

                // offset and limit after agg
                filterQueryAgg.queryText.append(String.format("\n OFFSET %d LIMIT %d", condAfter.offset, condAfter.limit));
            }

        }

        if (filterQueryAgg != null) {
            queryText = filterQueryAgg.queryText;
            params = filterQueryAgg.params;
        }

        logPostgresQuery(queryText);
        return new CosmosSqlQuerySpec(queryText.toString(), params);

    }

    /**
     * SQL, group aliases and known JSONB and text output columns of the aggregate SELECT.
     */
    record AggregateProjection(String sql, Map<String, String> groupAliases, Set<String> jsonbAliases,
                               Set<String> textAliases) {
    }

    /**
     * Generate the aggregate projection and capture the output names and types used by the outer filter.
     */
    static AggregateProjection generateAggregateSelect(Aggregate aggregate, QueryContext queryContext) {

        Checker.checkNotNull(aggregate, "aggregate");

        var select = new ArrayList<String>();

        // $1 $2 $3... used for aggregate function or group by that without alias "e.g. COUNT(1)" without " AS facetCount"
        var columnIndex = 1;

        var groupAliases = new HashMap<String, String>();
        var jsonbAliases = new HashSet<String>();
        var textAliases = new HashSet<String>();

        // set to hold the dotFieldName format of group by fields
        var dotFieldNameGroupBy = aggregate.groupBy.stream()
                .map(g -> FieldNameUtil.convertToDotFieldName(g)).collect(Collectors.toSet());

        if (StringUtils.isNotEmpty(aggregate.function)) {

            var functionParts = aggregate.function.split(",");

            // Add accumulators for each aggregate function
            for (var functionPart : functionParts) {

                // for functionPart = "SUM(c.room.area) AS areaSum"
                // for functionPart = "COUNT(1) AS facetCount"

                // { SUM(c.room.area), areaSum }
                // { COUNT(1), facetCount }
                var functionAndAlias = AggregateUtil.extractFunctionAndAlias(functionPart);

                // SUM(c.room.area)
                // COUNT(1)
                var function = functionAndAlias.getLeft();

                // areaSum
                // facetCount
                var alias = functionAndAlias.getRight();

                // c.room.area
                // 1
                var field = AggregateUtil.extractFieldFromFunction(function);

                // room.area
                var dotFieldName = FieldNameUtil.convertToDotFieldName(field);

                if(StringUtils.isEmpty(alias)){
                    // area
                    alias = PGAggregateUtil.getSimpleName(dotFieldName);

                    if(StringUtils.equalsAny(alias, "1", "*")){
                        // $1
                        alias = "$" + columnIndex++;
                    }
                }

                var formattedKey = "";
                if(StringUtils.equals(function, field)){
                    // function equals field(which means no aggregate function)
                    // c['address']['state'] as result

                    if(dotFieldNameGroupBy.contains(dotFieldName)){
                        formattedKey = PGKeyUtil.getFormattedKey4AggregateUsingTextKeys(dotFieldName, TableUtil.DATA);
                        groupAliases.putIfAbsent(dotFieldName, alias);
                        if (PGKeyUtil.isJsonbAggregateKey(dotFieldName)) {
                            jsonbAliases.add(alias);
                        } else {
                            textAliases.add(alias);
                        }
                    } else {
                        // just a simple query without aggregate function
                        // data->'address'->>'state'
                        formattedKey = PGKeyUtil.getFormattedKey(dotFieldName);
                        textAliases.add(alias);
                    }

                } else if(StringUtils.containsIgnoreCase(function, "array_length(")) {
                    // array_length works for a jsonb array
                    // data->'floor'->'rooms'  as a jsonb array
                    formattedKey = PGKeyUtil.getFormattedKey4JsonWithAlias(dotFieldName, TableUtil.DATA);
                } else if(StringUtils.startsWithIgnoreCase(function, "MIN(") || StringUtils.startsWithIgnoreCase(function, "MAX(")) {
                    // (data->'room'->>'area')::numeric
                    // or (data->>'timeSeries')::text

                    // Resolve the operand type before choosing the SQL expression for MIN/MAX.

                    Object typeObject = getTypeObjectOfField(queryContext, dotFieldName);
                    formattedKey = PGKeyUtil.getFormattedKeyWithAlias(dotFieldName, TableUtil.DATA, typeObject);
                    // MIN and MAX return the same type as their argument.
                    if (typeObject instanceof String) {
                        textAliases.add(alias);
                    }

                } else if(StringUtils.startsWithIgnoreCase(function, "COUNT(")){
                    // COUNT will not need calculation in numeric, just use data->>'key'
                    formattedKey = PGKeyUtil.getFormattedKeyWithAlias(dotFieldName, TableUtil.DATA, "");
                } else {
                    // default for numeric (SUM, AVG, etc.)
                    // return (data->>'key')::numeric
                    formattedKey =  PGKeyUtil.getFormattedKeyWithAlias(dotFieldName, TableUtil.DATA, 0);
                }


                if(Strings.CS.equalsAny(field, "1", "*")){
                    // do nothing, the COUNT(1) should not be changed
                } else {
                    // SUM(rooms.area) -> SUM(data->'room'->>'area')
                    function = Strings.CS.replace(function, field, formattedKey);
                }

                // for array_length
                // array_length not work in postgres JSONB column, use jsonb_array_length instead
                if(Strings.CI.contains(function, "array_length(")){

                    // replace array_length with jsonb_array_length
                    // and add a CASE statement to handle non-array values for robustness ( e.g. empty string "")

                    // remove formattedKey from function
                    function = Strings.CS.replace(function, formattedKey, "");

                    // replace array_length with a complicated CASE jsonb_array_length
                    var replacementSQL = """
                            jsonb_array_length(
                              CASE
                                WHEN jsonb_typeof(%s) = 'array'
                                  THEN %s
                                ELSE '[]'::jsonb
                              END
                            """;

                    replacementSQL = String.format(replacementSQL, formattedKey, formattedKey);

                    function = Strings.CI.replace(function, "array_length(", replacementSQL);
                }

                select.add("%s AS \"%s\"".formatted(function, alias));
            }

        }

        if (CollectionUtils.isNotEmpty(dotFieldNameGroupBy)) {

            for(var groupBy : dotFieldNameGroupBy){
                if(StringUtils.isBlank(groupBy) || groupAliases.containsKey(groupBy)){
                    // if already done this field in the aggregate function, skip
                    continue;
                }
                var simpleName = PGAggregateUtil.getSimpleName(groupBy);

                // group by should use json. because you can do a groupBy on a jsonb field.
                var formattedKey = PGKeyUtil.getFormattedKey4AggregateUsingTextKeys(groupBy, TableUtil.DATA);
                select.add("%s AS \"%s\"".formatted(formattedKey, simpleName));
                groupAliases.put(groupBy, simpleName);
                if (PGKeyUtil.isJsonbAggregateKey(groupBy)) {
                    jsonbAliases.add(simpleName);
                } else {
                    textAliases.add(simpleName);
                }
            }

        }

        if (select.isEmpty()) {
            throw new IllegalArgumentException("aggregate and function cannot both be empty");
        }

        return new AggregateProjection(String.join(", ", select), groupAliases, jsonbAliases, textAliases);
    }

    /**
     * Resolve the field type for MIN/MAX, sampling the document only for JSONB fields.
     *
     * @param queryContext database context used for sampling
     * @param dotFieldName field path such as {@code id} or {@code room.area}
     * @return {@code 0} for numeric or {@code ""} for text
     */
    static Object getTypeObjectOfField(QueryContext queryContext, String dotFieldName) {
        // The physical id column is declared TEXT, so its type is known even without rows to sample.
        if (TableUtil.ID.equals(dotFieldName)) {
            return "";
        }

        var schemaName = queryContext.schemaName;
        var tableName = queryContext.tableName;
        var jsonFieldName = PGKeyUtil.getFormattedKey4JsonWithAlias(dotFieldName, TableUtil.DATA);
        var textFieldName = PGKeyUtil.getFormattedKeyWithAlias(dotFieldName, TableUtil.DATA, "");

        var jsonbType = "";

        try(var conn = queryContext.databaseImpl.getDataSource().getConnection()){

            var sql = """
                    SELECT jsonb_typeof(%s) AS jsonb_type
                    FROM %s.%s
                    WHERE %s != ''
                    LIMIT 1
                    """.formatted(jsonFieldName, schemaName, tableName, textFieldName);
            try (var stmt = conn.createStatement()) {
                try(var rs = stmt.executeQuery(sql)){
                    if (rs.next()) {
                        jsonbType=rs.getString("jsonb_type");
                    }
                }
            }

        } catch (SQLException e) {
            throw new IllegalStateException("Failed to determine the type of field '%s'. %s.%s"
                    .formatted(dotFieldName, schemaName, tableName), e);
        }
        return "string".equals(jsonbType) ? "" : 0;
    }

    /**
     * Generate the sort queryText for aggregate results.
     *
     * @param sort list of sort key and orders
     * @return sort queryText
     */
    static String buildAggregateSorts(List<String> sort) {

        if(CollectionUtils.isEmpty(sort)){
            return "";
        }

        var sortMap = new LinkedHashMap<String, String>();

        for (int i = 0; i < sort.size(); i++) {
            if (i % 2 == 0) {
                var direction = sort.get(i + 1).toUpperCase();
                if(StringUtils.equals(direction, "ASC")){
                    // this is added to be compatible with cosmosdb
                    // because cosmosdb acts the same as "ASC NULLS FIRST" / "DESC NULLS LAST"
                    direction = "ASC NULLS FIRST";
                } else {
                    direction = "DESC NULLS LAST";
                }
                sortMap.put(sort.get(i), direction);
            }
        }

        return sortMap.entrySet().stream()
                .map(entry -> String.format(" \"%s\" %s", entry.getKey(), entry.getValue().toUpperCase()))
                .collect(Collectors.joining(",", "\n ORDER BY", ""));
    }


    /**
     * Generate the sort queryText
     *
     * @param sort list of sort key and orders
     * @return sort queryText
     */
    static String buildSorts(List<String> sort, String collate) {

        if(CollectionUtils.isEmpty(sort)){
            return "";
        }

        var sortMap = new LinkedHashMap<String, String>();

        // record the first order "ASC" or "DESC"
        var firstOrder = "";

        for (int i = 0; i < sort.size(); i++) {
            if (i % 2 == 0) {
                sortMap.put(sort.get(i), sort.get(i + 1));
            }
            if(i == 1){
                firstOrder = sort.get(i);
            }
        }

        if(!sortMap.keySet().contains("_ts")){
            // when sort does not include "_ts", we add a second sort of _ts, in order to get a more stable sort result for postgres
            sortMap.put("_ts", firstOrder);
        }

        if(!sortMap.keySet().contains("id")){
            // when sort does not include "id", we add a second sort of id, in order to get a definite sort result for postgres
            // because even using "_ts", multiple records may have the same _ts. like "1742189103.273"
            sortMap.put("id", firstOrder);
        }

        var ret = sortMap.entrySet().stream()
                .filter(entry -> StringUtils.isNotBlank(entry.getKey()))
                .map(entry -> String.format(" %s", PGSortUtil.getFormattedKey4Sort(entry.getKey(), entry.getValue().toUpperCase(), collate)))
                .collect(Collectors.joining(",", " ORDER BY", ""));
        return ret;
    }

    /**
     * Generate a count query spec for postgres from a Condition obj
     * @param coll
     * @param cond
     * @param partition
     * @return querySpec for postgres
     */
    public static CosmosSqlQuerySpec toQuerySpecForCount(String coll, Condition cond, String partition) {

        // When rawSql is set, other filter / limit / offset / sort will be ignored.
        if (cond.rawQuerySpec != null) {
            return cond.rawQuerySpec;
        }

        var schema = TableUtil.checkAndNormalizeValidEntityName(coll);
        var table = TableUtil.checkAndNormalizeValidEntityName(partition);

        var select = "COUNT(*)";

        var initialText = String.format("SELECT %s FROM %s.%s", select, schema, table);
        var initialParams = new ArrayList<CosmosSqlParameter>();
        var initialConditionIndex = new AtomicInteger(0);
        var initialParamIndex = new AtomicInteger(0);

        var queryContext = QueryContext.create();
        var filterQuery = generateFilterQuery(cond, initialText, initialParams, initialConditionIndex, initialParamIndex, queryContext);

        var queryText = filterQuery.queryText;
        var params = filterQuery.params;

        // sort
        // not needed for count

        // offset and limit
        // not needed for count

        logPostgresQuery(queryText);
        return new CosmosSqlQuerySpec(queryText.toString(), params);

    }

    /**
     * log the query text for pg at info level
     *
     * <p>
     *     we may change the log level to trace in the future, if this is too noisy
     * </p>
     * @param queryText
     */
    static void logPostgresQuery(CharSequence queryText) {
        if (log.isInfoEnabled()) {
            log.info("postgresQueryText:{}", queryText);
        }
    }


    /**
     * filter parts
     *
     * @param cond        condition
     * @param selectPart  queryText
     * @param params      params
     * @param queryContext context info for query, especially using join
     */
    static FilterQuery generateFilterQuery(Condition cond, String selectPart, List<CosmosSqlParameter> params,
                                    AtomicInteger conditionIndex, AtomicInteger paramIndex, QueryContext queryContext) {

        // process raw sql
        if (cond.rawQuerySpec != null) {
            conditionIndex.getAndIncrement();
            params.addAll(cond.rawQuerySpec.getParameters());
            String rawQueryText = processNegativeQuery(cond.rawQuerySpec.getQueryText(), cond.negative);
            return new FilterQuery(rawQueryText,
                    params, conditionIndex, paramIndex);
        }

        // process filters

        var queryTexts = new ArrayList<String>();

        // filter parts
        var connectPart = getConnectPart(conditionIndex);

        var join = new LinkedHashSet(cond.join);

        // if under after aggregation context, the select alias will be empty(data->xxx should not be used for afterAggregation)
        // see QueryContext.afterAggregation for detail
        var selectAlias = queryContext.afterAggregation ? "" :TableUtil.DATA;

        for (var entry : cond.filter.entrySet()) {

            if (StringUtils.isEmpty(entry.getKey())) {
                // ignore when key is empty
                continue;
            }

            var subFilterQueryToAdd = "";

            if (entry.getKey().startsWith(SubConditionType.AND)) {
                // sub query AND
                var subQueries = extractSubQueries(cond, entry.getValue());
                subFilterQueryToAdd = generateFilterQuery4List(subQueries, "AND", params, conditionIndex, paramIndex, queryContext);
            } else if (entry.getKey().startsWith(SubConditionType.OR)) {
                // sub query OR
                var subQueries = extractSubQueries(cond, entry.getValue());
                subFilterQueryToAdd = generateFilterQuery4List(subQueries, "OR", params, conditionIndex, paramIndex, queryContext);

            } else if (entry.getKey().startsWith(SubConditionType.NOT)) {
                // sub query NOT
                var subQueries = extractSubQueries(cond, entry.getValue());
                if (CollectionUtils.isNotEmpty(subQueries)) {
                    var subQueryWithNot = Condition.filter(SubConditionType.AND, subQueries).join(cond.join).not();
                    // recursively generate the filterQuery with negative flag true
                    var filterQueryWithNot = generateFilterQuery(subQueryWithNot, "", params, conditionIndex, paramIndex, queryContext);
                    subFilterQueryToAdd = " " + removeConnectPart(filterQueryWithNot.queryText.toString());
                }
            } else if (entry.getKey().startsWith(SubConditionType.EXPRESSION)) {
                // support expression using combination of function and the basic operators
                // e.g.: Condition.filter("$EXPRESSION exp1", "c.age / 10 < ARRAY_LENGTH(c.skills)");

                if ((entry.getValue() instanceof String expressionStr)) {
                    //only support expression write in string
                    subFilterQueryToAdd = PGExpressionConvertUtil.convert(expressionStr);
                }

            } else {
                // normal "key = value" expression
                var exp = parse(entry.getKey(), entry.getValue(), join, queryContext);
                var expQuerySpec = exp.toQuerySpec(paramIndex, selectAlias);
                subFilterQueryToAdd = expQuerySpec.getQueryText();
                params.addAll(expQuerySpec.getParameters());

            }

            if (StringUtils.isNotEmpty(subFilterQueryToAdd)) {
                queryTexts.add(subFilterQueryToAdd);
                conditionIndex.getAndIncrement();
            }
        }
        var queryText = String.join(" AND", queryTexts);

        //negative
        queryText = processNegativeQuery(queryText, cond.negative);

        //add WHERE part
        if (StringUtils.isNotBlank(queryText)) {
            queryText = connectPart + queryText;
        }

        //add SELECT part
        queryText = selectPart + queryText;

        return new FilterQuery(queryText, params, conditionIndex, paramIndex);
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
     * @param parentCond
     * @param value
     */
    static List<Condition> extractSubQueries(Condition parentCond, Object value) {
        if (value == null) {
            return List.of();
        }

        if (value instanceof Condition || value instanceof Map<?, ?>) {
            // single condition
            return List.of(extractSubQuery(parentCond, value));
        } else if (value instanceof List<?>) {
            // multi condition
            var listValue = (List<Object>) value;
            return listValue.stream().map(v -> extractSubQuery(parentCond, v)).filter(Objects::nonNull).collect(Collectors.toList());
        }

        return List.of();
    }

    /**
     * extract subQuery for SUB_COND_AND / SUB_COND_OR 's filter value, single condition only.
     *
     * @param parentCond
     * @param value
     */
    static Condition extractSubQuery(Condition parentCond, Object value) {
        if (value == null) {
            return null;
        }

        if (value instanceof Condition childCond) {
            // Sub conditions can define their own join, especially for $ELEM_MATCH.
            // Inherit parent joins without overwriting the child-local joins.
            return childCond.copy().join(mergeJoins(parentCond, childCond));
        } else if (value instanceof Map<?, ?> map) {
            return Condition.fromSubConditionMap(map).join(mergeJoins(parentCond, null));
        } else if (value instanceof Collection<?>) {
            throw new IllegalArgumentException("Cannot convert input to a single condition. Ensure the input is a single value(not a collection)." + value);
        }
        throw new IllegalArgumentException("Invalid input. expect a condition or a map. " + value);
    }

    static Set<String> mergeJoins(Condition parentCond, Condition childCond) {
        var joins = new LinkedHashSet<String>();
        if (parentCond != null && CollectionUtils.isNotEmpty(parentCond.join)) {
            joins.addAll(parentCond.join);
        }
        if (childCond != null && CollectionUtils.isNotEmpty(childCond.join)) {
            joins.addAll(childCond.join);
        }
        return joins;
    }

    /**
     * @param conds          conditions
     * @param operator4SubConds         "AND", "OR"
     * @param params         sql params
     * @param conditionIndex increment index for conditions (for uniqueness of param names)
     * @param paramIndex     increment index for params (for uniqueness of param names)
     * @param queryContext   context info for query. especially using join
     * @return query text
     */
    static String generateFilterQuery4List(List<Condition> conds, String operator4SubConds, List<CosmosSqlParameter> params, AtomicInteger conditionIndex, AtomicInteger paramIndex, QueryContext queryContext) {
        List<String> subTexts = new ArrayList<>();
        //List<String> originSubTexts = new ArrayList<>();

        for (var subCond : conds) {

            var subFilterQuery = generateFilterQuery(subCond,"", params, conditionIndex,
                    paramIndex, queryContext);

            var subText = removeConnectPart(subFilterQuery.queryText.toString());
            subTexts.add(subText);

            params = subFilterQuery.params;
            conditionIndex = subFilterQuery.conditionIndex;
            paramIndex = subFilterQuery.paramIndex;

        }

        var subFilterQuery = subTexts.stream().filter(t -> StringUtils.isNotBlank(t))
                .collect(Collectors.joining(" " + operator4SubConds + " ", " (", ")"));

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
     * parse key and value to generate a valid expression
     * @param key filter's key
     * @param value filter's value
     * @param queryContext context of the Expression(e.g. under join which uses a json path expression)
     * @return expression for WHERE clause
     */
    public static Expression parse(String key, Object value, Set<String> join, QueryContext queryContext) {

        //simple expression
        var simpleMatcher = Condition.simpleExpressionPattern.matcher(key);
        if (simpleMatcher.find()) {
            var parsedKey = simpleMatcher.group(1);
            var operator = simpleMatcher.group(2);
            return parseExpression4SimpleMatcher(key, parsedKey, value, operator, join, queryContext);
        }

        //subquery expression
        var subqueryMatcher = Condition.subQueryExpressionPattern.matcher(key);

        if (subqueryMatcher.find()) {
            var joinKey = subqueryMatcher.group(1);
            var filterKey = subqueryMatcher.group(3);
            var operator = subqueryMatcher.group(2);

            if (CollectionUtils.isEmpty(join)) {
                return new PGSubQueryExpression(joinKey, filterKey, value, operator);
            } else {
                return new PGSubQueryExpression4Join(joinKey, filterKey, value, operator, join, queryContext);
            }
        }

        // $ELEM_MATCH query
        if(SubConditionType.ELEM_MATCH.equals(key)
                && CollectionUtils.isNotEmpty(join)
                && value instanceof Map<?, ?> mapValue
                && !mapValue.isEmpty()) {

            // using $ELEM_MATCH in join query
            return new PGElemMatchExpression4Join(key, (Map<String, Object>)mapValue, join, queryContext);

        }

        //default key / value expression
        // TODO PGOrExpressions for join

        return parseExpression4SimpleMatcher(key, key, value, "", join, queryContext);
    }

    /**
     * parse a key / value / operator to a valid simple expression
     *
     * @param key original key in the filter
     * @param parsedKey parsed key in the filter
     * @param value value in the filter
     * @param operator operator for the expression
     * @param queryContext context of the Expression(e.g. under join which uses a json path expression)
     * @return
     */
    static Expression parseExpression4SimpleMatcher(String key, String parsedKey, Object value, String operator, Set<String> join, QueryContext queryContext) {
        if (key.contains(" OR ")) {
            return new PGOrExpressions(parsedKey, value, operator, queryContext.jsonbAggregateAliases,
                    queryContext.textAggregateAliases);
        } else {
            if (CollectionUtils.isEmpty(join)) {
                return new PGSimpleExpression(parsedKey, value, operator, queryContext.jsonbAggregateAliases,
                        queryContext.textAggregateAliases);
            } else {
                return new PGSimpleExpression4Join(parsedKey, value, operator, join, queryContext);
            }
        }
    }

}
