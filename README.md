# java-cosmos: A lightweight Azure CosmosDB client for Java

java-cosmos is a client for Azure CosmosDB 's SQL API (also called documentdb formerly). Which is an opinionated library aimed at ease of use for CRUD and find (aka. query).

[![Java CI with Maven](https://github.com/thunderz99/java-cosmos/actions/workflows/maven.yml/badge.svg)](https://github.com/thunderz99/java-cosmos/actions/workflows/maven.yml)

## Background

* Microsoft's official Java CosmosDB client is verbose to use

## Disclaimer

* This is an alpha version, and features are focused to CRUD and find at present.
* Mininum supported Java runtime: JDK 17

## Quickstart

### Add dependency

```xml
<!-- Add new dependency -->

<dependency>
  <groupId>com.github.thunderz99</groupId>
    <artifactId>java-cosmos</artifactId>
<version>0.8.44</version>
</dependency>
```

### Start programming

```java
import io.github.thunderz99.cosmos.Cosmos

import java.util.ArrayList;

public static void main(String[]args){
        var cosmosAccount =new CosmosBuilder().withConnectionString(System.getenv("YOUR_CONNECTION_STRING")).build();
        var db = cosmosAccount.getDatabase("Database1");
        db.upsert("Collection1",new User("id011","Tom","Banks"))

        var cond=Condition.filter(
        "id","id010", // id equal to 'id010'
        "lastName","Banks", // last name equal to Banks
        "firstName !=","Andy", // not equal
        )
        .sort("lastName","ASC") //optional order
        .offset(0) //optional offset
        .limit(100); //optional limit

        var users=db.find("Collection1",cond).toList(User.class)
        }

class User {

    public String id;
    public String firstName;
    public String lastName;
    public String location;
    public int age;
    public List<Parent> parents = new ArrayList<>();

    public User(String id, String firstName, String lastName) {
        this.id = id;
        this.firstName = firstName;
        this.lastName = lastName;
    }

    public User(String id, String firstName, String lastName,List<Parent> parents) {
        this.id = id;
        this.firstName = firstName;
        this.lastName = lastName;
        this.parents=parents;
    }
}

class Parent{
    public String firstName;
    public String lastName;

    public Parent(String firstName, String lastName){
        this.firstName = firstName;
        this.lastName = lastName;
    }
}

```

## More examples

### Work with partitions

```java
// Save user into Coll:Collection1, partition:Users.
// If you do not specify the partition. It will default to coll name.
var db = cosmosAccount.getDatabase("Database1");
db.upsert("Collection1", new User("id011", "Tom", "Banks",List.of(new Parent("Tom","John"),new Parent("Jerry":"Jones"))), "Users");

// The default partition key is "_partition", so we'll get a json like this:
// {
//    "id": "id011",
//    "firstName": "Tom",
//    "lastName": "Banks",
//    "parents": [{"firstName": "Tom","lastName": "John"},{"firstName": "Tom","Jerry": "Jones"}],
//    "_partition": "Users"
// }
```

### Create database and collection dynamically

```java
var db = cosmosAccount.createIfNotExist("Database1", "Collection1");
db.upsert("Collection1", new User("id011", "Tom", "Banks"))

// create a collection with uniqueIndexPolicy
var uniqueKeyPolicy = Cosmos.getUniqueKeyPolicy(Set.of("/_uniqueKey1", "/_uniqueKey2"));
var db = cosmos.createIfNotExist("Database1", "Collection2", uniqueKeyPolicy);
```

### CRUD

```java
var db = cosmosAccount.getDatabase("Database1");

// Create
db.create("Collection1", new User("id011", "Tom", "Banks"), "Users");

// Read
var user1 = db.read("Collection1", "id001", "Users").toObject(User.class);

// Update
user1.lastName = "Updated";
db.update("Collection1", user1, "Users");

// Upsert
db.upsert("Collection1", user1, "Users");

// Delete
db.delete("Collection1", user1,id, "Users");
```

### Batch Operation
> Note: Batch operation is transactional. The maximum number of operations is 100.
> https://learn.microsoft.com/en-us/azure/cosmos-db/nosql/transactional-batch?tabs=java
```java
var db = cosmosAccount.getDatabase("Database1");

// Create
db.batchCreate("Collection1", List.of(new User("id011", "Tom", "Banks")), "Users");

// Upsert
db.batchUpsert("Collection1", List.of(user1), "Users");

// Delete
db.batchDelete("Collection1", List.of(user1), "Users");
// or
db.batchDelete("Collection1", List.of(user1.id), "Users");

```

### Bulk Operation
> Note: Bulk operation is NOT transactional. Have no number limit in theoretically.
> https://learn.microsoft.com/en-us/azure/cosmos-db/bulk-executor-overview
```java
var db = cosmosAccount.getDatabase("Database1");

// Create
db.bulkCreate("Collection1", List.of(new User("id011", "Tom", "Banks")), "Users");

// Upsert
db.bulkUpsert("Collection1", List.of(user1), "Users");

// Delete
db.bulkDelete("Collection1", List.of(user1), "Users");
// or
db.bulkDelete("Collection1", List.of(user1.id), "Users");

```

### Partial Update

```java
// Do a partial update. This is implemented by reading the original data / merging original data and the partial data to update / updating using the merged data
db.updatePartial("Collection", user1.id, Map.of("age", 20, "lastName", "Hanks",...), "Users")

// Considering optimistic-concurrency-control(OCC)
// Cosmosdb using _etag to accomplish optimistic-concurrency
// see https://docs.microsoft.com/en-us/azure/cosmos-db/sql/database-transactions-optimistic-concurrency#optimistic-concurrency-control
  
// When thread1 and thread2 partially update the same user1 with different fields.
// e.g:
// thread1. Partially update the "age" field to 20
db.updatePartial("Collection", user1.id, Map.of("age", 20), "Users");

// thread2. Partially update the "lastName" field to "Hanks"
db.updatePartial("Collection", user1.id, Map.of("lastName", "Hanks"), "Users");

// this will not throw a 412 Precondition Failed Exception.
// It is implemented by comparing the etag, if not match , read the original data, get the newest etag, and do merge and update again.


```



### Partial Update with Optimistic Concurrency Control (OCC)

```java
// For some reason(e.g. 2 threads may update the same field), if you want to obey the OCC rule and throw a 412 Precondition Failed Exception, you can set the following checkETag option to true and pass the previous etag.
// The checkETag option defaults to false, because when using partial update, in most cases we do not need an OCC.

// Hold the current etag.
var originData = db.read("Collection", user1.id, "Users").toMap();
var etag = originData.getOrDefault("_etag", "").toString();

// thread1. Partially update the "age" field to 20, "status" to "enabled", and add "_etag" for OCC.
db.updatePartial("Collection", user1.id, Map.of("age", 20, "status", "enabled", "_etag", etag), "Users", PartialUpdateOption.checkETag(true));

// thread2. Partially update the "lastName" field to "Hanks", "status" to "disabled", and add "_etag" for OCC.
// if thread2 is executed after thread1, a CosmosException with statusCode 412(Precondition Failed Exception) will be thrown.
db.updatePartial("Collection", user1.id, Map.of("lastName", "Hanks", "status", "disabled", "_etag", etag), "Users", PartialUpdateOption.checkETag(true));

```

### Patch (Similar to JSON Patch)

For details please refer to official SDK's [document](https://docs.microsoft.com/en-us/azure/cosmos-db/partial-document-update#supported-operations)

```java 
    var operations = PatchOperations.create()
                        // insert Golang at index 1
                        .add("/skills/1", "Golang") 
                        // set a new field
                        .set("/contents/sex", "Male"); 
    db.patch("Collection", id, operations, "Users");
```

The main difference between Partial update and Patch is that:

* Partial update is focused at insert/replace fields' values. And is able to support updating 10 more fields in one call.
* Patch is focused to implementing a method similar to JSON Patch, which supports more complicated ops like "Add, Set, Replace, Remove, Increment". And is not able to support ops exceeding 10 in one patch call.

### Batch Patch

Batch patch applies document-specific patch operations in a single transaction. All target documents must belong to the supplied partition. If any document is missing or any patch fails, the complete batch is rolled back and an exception is thrown.

```java
var patchList = List.of(
        BatchPatchOperation.of("id001", PatchOperations.create().set("/status", "ENABLED")),
        BatchPatchOperation.of("id002", PatchOperations.create()
                .set("/status", "DISABLED")
                .increment("/version", 1))
);

List<CosmosDocument> updated = db.batchPatch("Collection1", patchList, "Users");
```

A batch can contain at most 100 documents, and each document can contain at most 10 patch operations. MongoDB transactions require a deployment that supports transactions, such as a replica set or sharded cluster.

### Bulk Patch

Bulk patch is a non-transactional bulk operation for patch updates.

```java
// 1) Apply the same patch operations to multiple ids
var ids = List.of("id001", "id002", "id003");
var operations = PatchOperations.create()
        .set("/status", "ENABLED")
        .increment("/version", 1);

var result1 = db.bulkPatch("Collection1", ids, operations, "Users");

// 2) Apply different patch operations per id
var patchList = List.of(
        BulkPatchOperation.of("id001", PatchOperations.create().set("/status", "ENABLED")),
        BulkPatchOperation.of("id002", PatchOperations.create().set("/status", "DISABLED"))
);

var result2 = db.bulkPatch("Collection1", patchList, "Users");
```

Return value is `CosmosBulkResult`:

* `successList`: patched documents (or document ids depending on implementation)
* `fatalList`: failed items with `CosmosException` (for example, target id not found)

### Complex queries

```java
    var cond=Condition.filter(
        "id","id010", // id equal to 'id010'
        "lastName","Banks", // last name equal to Banks
        "firstName !=","Andy", // not equal
        "firstName LIKE","%dy%", // see cosmosdb LIKE
        "location",List.of("New York","Paris"), // location is 'New York' or 'Paris'. see cosmosdb IN 
        "skills =",List.of("Java","React"), // skills equals array ["Java", "React"] exactly 
        "age >=",20, // see cosmosdb compare operators
        "firstName STARTSWITH","H", // see cosmosdb STARTSWITH
        "desciption CONTAINS","Project manager",// see cosmosdb CONTAINS
        "fullName.last RegexMatch","[A-Z]{1}ank\\w+$", // see cosmosdb RegexMatch
        "mail !=",Condition.key("mail2"), // using field a compares to field b
        "certificates IS_DEFINED",true, // see cosmosdb IS_DEFINED
        "families.villa IS_DEFINED",false, // see cosmosdb IS_DEFINED
        "age IS_NUMBER",true, // see cosmosdb type check functions
        "tagIds ARRAY_CONTAINS","T001", // see cosmosdb ARRAY_CONTAINS
        "tagIds ARRAY_CONTAINS_ANY",List.of("T001","T002"), // see cosmosdb EXISTS
        "tags ARRAY_CONTAINS_ALL name",List.of("Java","React"), // see cosmosdb EXISTS
        "$OR",List.of( // add an OR sub condition
        Condition.filter("position","leader"),  // subquery's fields/order/offset/limit will be ignored
        Condition.filter("organization.id","executive_committee")
        ),
        "$OR 2",List.of( // add another OR sub condition (name it $OR xxx in order to avoid the same key to a previous $OR )
        Condition.filter("position","leader"),  // subquery's fields/order/offset/limit will be ignored
        Condition.filter("organization.id","executive_committee")
        ),
        "$AND",List.of(
        Condition.filter("tagIds ARRAY_CONTAINS_ALL",List.of("T001","T002")).not() // A negative condition. see cosmosdb NOT
        Condition.filter("city","Tokyo")
        ),
        "$NOT",Map.of("lastName CONTAINS","Willington"), // A negative query using $NOT
        "$NOT 2",Map.of("$OR 3",  // A nested filter using $NOT and $OR
        List.of(
          Map.of("lastName", ""),  // note they will do the same thing using Condition.filter or Map.of
          Map.of("age >=", 20)
        )
      )
    )
    .fields("id", "lastName", "age", "organization.name") // select certain fields
    .sort("lastName", "ASC") //optional sort
    .offset(0) //optional offset
    .limit(100); //optional limit

    var users = db.find("Collection1", cond).toList(User.class);
```

### Sorting by multiple fields

Pass field and direction pairs to `sort`. For offset pagination on a fixed result set,
use a unique final field to break ties between rows with the same date and timestamp.

```java
var condition = Condition.filter("memberId", memberIds)
        .sort("beginDate", "ASC", "_ts", "ASC", "id", "ASC")
        .offset(0).limit(500);
var page = db.find("Collection1", condition, "History");
```

MongoDB and PostgreSQL use all three fields in this example. Regular Cosmos DB queries
use only `beginDate` by default, so ties on that field have no explicit tie-breaker.
If the container has a matching composite index, enable all fields for that query.

```java
var indexedQuery = condition.copy().allowCosmosDbMultiSort(true);
var indexedPage = db.find("Collection1", indexedQuery, "History");
```

**Upgrading from 0.8.43** — Review existing Cosmos DB queries that rely on multiple
sort fields. To retain their previous ordering, set `allowCosmosDbMultiSort(true)`
on each such query. The setting defaults to `false` and does not affect aggregate
queries or raw SQL.


### Iterate find results (findToIterator)

Find data to return an iterator instead of a list.
Using this iterator can reduce memory consumption compared to the normal find method, when dealing with large data(e.g. size over 10, 000).

```java
 var cond = Condition.filter(
   "id>=", "id010", // id greater or equal to 'id010'
   "status", "active" // active user only
 )
 .order("userId", "ASC")
 .limit(10000); 

 var iterator = db.findToIterator("Collection1", cond, "Users");
 while(iterator.hasNext()){
   var user = iterator.next().toObject(User.class);
   // do something here(e.g. write to a CSV file)
 }
}
```





### Aggregates

```java
    // support aggregate function: COUNT, AVG, SUM, MAX, MIN
    // see https://docs.microsoft.com/en-us/azure/cosmos-db/sql-query-aggregate-functions
    var aggregate=Aggregate.function("COUNT(1) AS facetCount").groupBy("location","gender");

    var result=db.aggregate("Collection1",aggregate,Condition.filter("age >=",20));

    // will generate a sql like this:
    /* SELECT COUNT(1) as facetCount, c.location, c.gender WHERE age >= 20 GROUP BY c.location, c.gender
     */

    // Also supports filtering the aggregation result
    var aggregate=Aggregate.function("COUNT(1) AS facetCount").groupBy("location","gender")
    .conditionAfterAggregate(Condition.filter("facetCount >",1)) // filter after aggregation
    ;
```

#### Filtering Cosmos DB aggregate results

Use `conditionAfterAggregate` with `groupBy` to filter the grouped results.
Write filter keys as output field names; the query builder uses `c` for the
source documents and `agg` for the outer results. This scope is preserved in
list filters, shorthand `OR`, and nested `$AND`, `$OR`, and `$NOT` conditions.

```java
var aggregate = Aggregate.function("COUNT(1) AS counts")
        .groupBy("id")
        .conditionAfterAggregate(Condition.filter("id", List.of("UNIT001", "UNIT002"))
                .sort("id", "DESC").offset(1).limit(1));

var result = db.aggregate("Collection1", aggregate, Condition.filter());
```

The generated query binds the ID list as `@param000_id`:

```sql
SELECT * FROM (
    SELECT COUNT(1) AS counts, c["id"] FROM c GROUP BY c["id"]
) agg
WHERE (ARRAY_CONTAINS(@param000_id, agg["id"]))
ORDER BY agg["id"] DESC OFFSET 1 LIMIT 1
```

For grouped IDs `UNIT001`, `UNIT002`, and `UNIT003`, each occurring once, this
returns `UNIT001` with `counts = 1`. Put sorting and pagination on the outer
condition to apply them after grouping.

Nested conditions use the same output fields, for example:

```java
var after = Condition.filter(SubConditionType.AND, List.of(
        Condition.filter("id", List.of("UNIT001", "UNIT002")),
        Condition.filter(SubConditionType.OR, List.of(
                Condition.filter("counts >", 1),
                Condition.filter("id", "UNIT001")))));
aggregate.conditionAfterAggregate(after);
```

All generated field references in this outer predicate use `agg`. An empty
membership list still generates `1=0`; an explicit `=` or `!=` with a list
compares the entire array. For `ARRAY_CONTAINS_ANY` / `ARRAY_CONTAINS_ALL` on
an array present in the grouped output, the array source uses `agg` and the
element uses `x`. Conditions using `.join(...)`, including `$ELEM_MATCH`, also
read the grouped array through `agg` and use a local alias for its elements.
Raw SQL and `$EXPRESSION` strings are used as written, so supply their aliases
explicitly.

#### Filtering PostgreSQL aggregate results

Pass Java strings, numbers, or booleans to `conditionAfterAggregate` to filter
JSONB group keys. String lists match any of their values. Use the output alias
in the outer condition when the grouping field is projected with `AS`.

`STARTSWITH`, `ENDSWITH`, `CONTAINS`, and `RegexMatch` match the text of a
JSONB group key. In a shorthand `OR` filter, the trailing operator applies to
each field. For example, when grouping by `sheetContentId` (projected as
`sheetKey`) and `name`, `Condition.filter("sheetKey OR name STARTSWITH", "B")`
returns groups where either value starts with `B`.

```java
var bySheet = Aggregate.function("c.sheetContentId AS sheetKey, COUNT(*) AS counts")
        .groupBy("sheetContentId")
        .conditionAfterAggregate(Condition.filter("sheetKey", List.of("010", "100"))
                .sort("sheetKey", "DESC"));

var byAge = Aggregate.function("COUNT(*) AS counts")
        .groupBy("age")
        .conditionAfterAggregate(Condition.filter("age >", 20));
```

PostgreSQL infers the comparison type from each filter value and applies the
same conversions as ordinary filters. The outer predicates for these examples
are:

```sql
WHERE ("sheetKey" #>> '{}') = ANY(@param000_sheetKey)
WHERE NULLIF("age" #>> '{}', '')::numeric > @param000_age
```

A string parameter like `"010"` keeps its leading zero. Both JSON number
`21` and JSON string `"21"` match a numeric condition `> 20`. Numeric
comparisons treat an empty string as SQL `NULL`. Boolean parameters use
`::boolean`, including PostgreSQL's conversion of strings such as `"true"`.
Invalid numeric or boolean conversions cause the query to fail.

Grouping, result values and sorting use the projected column type, so a JSON
number and its string representation remain separate groups even when both
match the same filter. An explicit `=` with a list compares the whole JSON
array, and null filters keep their existing behavior. Cross-type scalar
conversion follows PostgreSQL's rules and can produce different results from
Cosmos DB.

Use `Condition.key(...)` to compare two projected fields. When one field is
SQL `text` and the other is `jsonb`, PostgreSQL compares the text with the
unquoted JSON string in either operand order. If the JSONB value is a number,
boolean, array, object, JSON null, or SQL `NULL`, the comparison yields SQL
`UNKNOWN`, so that predicate alone does not select the group. A SQL `NULL`
text operand also yields `UNKNOWN`.

`RegexMatch` also accepts a pattern from another projected field via
`Condition.key(...)`. Both operands must contain strings.

```java
var matchingNames = Aggregate.function("COUNT(1) AS counts")
        .groupBy("name", "memberId")
        .conditionAfterAggregate(Condition.filter("name =", Condition.key("memberId")));
```

### Multi-bucket conditional aggregates

Use `aggregateMultiBucket` when one record may match more than one independent
bucket and every bucket must be aggregated in one database request. This is
different from `groupBy`: the bucket conditions may overlap and may use
operators such as `ARRAY_CONTAINS_ANY`, `LIKE`, or a range expression.

The public API is:

```java
List<MultiBucketAggregateResult> aggregateMultiBucket(
        String coll,
        MultiBucketAggregate aggregate,
        Condition sharedCondition,
        String partition) throws Exception;

// Uses coll as the partition when crossPartition is false.
List<MultiBucketAggregateResult> aggregateMultiBucket(
        String coll,
        MultiBucketAggregate aggregate,
        Condition sharedCondition) throws Exception;
```

The request and result types are intentionally small data objects:

```java
public enum BucketAggregateFunction {
    COUNT, SUM, AVG, MIN, MAX
}

public class ConditionBucket {
    public String bucketId;
    public Condition condition;

    public static ConditionBucket of(String bucketId, Condition condition);
}

public class MultiBucketAggregate {
    public BucketAggregateFunction function;
    public String field;
    public List<ConditionBucket> buckets;

    public static MultiBucketAggregate of(
            BucketAggregateFunction function,
            String field,
            List<ConditionBucket> buckets);
}

public class MultiBucketAggregateResult {
    public String bucketId;
    public long matched;
    public Number value;
}
```

Create one aggregate specification and assign an opaque, caller-owned ID to
each bucket:

```java
import io.github.thunderz99.cosmos.condition.BucketAggregateFunction;
import io.github.thunderz99.cosmos.condition.Condition;
import io.github.thunderz99.cosmos.condition.ConditionBucket;
import io.github.thunderz99.cosmos.condition.MultiBucketAggregate;
import io.github.thunderz99.cosmos.dto.MultiBucketAggregateResult;

import java.util.List;

var sharedCondition = Condition.filter(
        "status", "active",
        "effectiveFrom <=", "2026-09-03",
        "effectiveTo >", "2026-09-03"
);

var buckets = List.of(
        ConditionBucket.of(
                "organization/root-01",
                Condition.filter(
                        "assignedOrgIds ARRAY_CONTAINS_ANY",
                        List.of("root-01", "team-01", "team-02")
                )
        ),
        ConditionBucket.of(
                "organization/root-02",
                Condition.filter(
                        "assignedOrgIds ARRAY_CONTAINS_ANY",
                        List.of("root-02", "team-02", "team-03")
                )
        )
);

var aggregate = MultiBucketAggregate.of(
        BucketAggregateFunction.SUM,
        "salary",
        buckets
);

List<MultiBucketAggregateResult> results = db.aggregateMultiBucket(
        "Members",
        aggregate,
        sharedCondition,
        "Members"
);
```

The result order is the same as the input bucket order. A record may contribute
to multiple buckets. `bucketId` is never used as a query alias; java-cosmos uses
safe internal aliases and maps them back after execution.

Example result:

```json
[
  {
    "bucketId": "organization/root-01",
    "matched": 3,
    "value": 1500000
  },
  {
    "bucketId": "organization/root-02",
    "matched": 1,
    "value": null
  }
]
```

`matched` is the number of records satisfying both `sharedCondition` and the
bucket condition. A caller that only needs a boolean can use
`result.matched > 0`. It is independent from `value`, so `matched > 0` together
with `value == null` means that records matched but none had a valid numeric
value in the target field.

Supported functions and empty-value behavior:

| Function | `value` |
| --- | --- |
| `COUNT` | Number of matched records; the target field is ignored |
| `SUM` | Sum of non-null numeric values, or `null` when there is no valid value |
| `AVG` | Average of non-null numeric values, or `null` when there is no valid value |
| `MIN` | Minimum non-null numeric value, or `null` when there is no valid value |
| `MAX` | Maximum non-null numeric value, or `null` when there is no valid value |

For a cross-partition Cosmos DB query, set the option on the shared condition:

```java
var sharedCondition = Condition.filter("status", "active")
        .crossPartition(true);

var results = db.aggregateMultiBucket(
        "Members",
        aggregate,
        sharedCondition
);
```

The shared condition contributes only its filter to the aggregate query.
`sort`, `offset`, `limit`, and selected `fields` are ignored. Bucket conditions
support nested `$AND`, `$OR`, and `$NOT` expressions and the normal comparison,
string, null-check, and array operators. Raw SQL, joins, `$EXPRESSION`, and
`$ELEM_MATCH` are not accepted by this API.

The request is rejected before database access when bucket IDs are blank or
duplicated, an `ARRAY_CONTAINS_ANY`/`ARRAY_CONTAINS_ALL` value is empty, a
non-`COUNT` target field is blank, an unsupported condition is used, or the
compiled request exceeds the configured complexity limits. The API never
returns partial bucket results.

PostgreSQL uses one `FILTER (WHERE ...)` aggregate query. Cosmos DB uses one
conditional multi-column aggregate query. MongoDB uses one `$facet` aggregation
pipeline. All three implementations execute one database request and never
fall back to one query per bucket.

### Increment

```java
    // support incrementing a number field 
    // see https://docs.microsoft.com/en-us/azure/cosmos-db/partial-document-update-getting-started?tabs=java

    // increment age by 1. Supports int / long / double.
    var result = db.increment("Collection1", "id1", "/age", 1, "Users");

    // increment age by -5
    var result = db.increment("Collection1", "id1", "/age", -5, "Users");


		// 404 Not Found Exception will be throw if the id does not exist
    var result = db.increment("Collection1", "not exist id", "/name", 1, "Users");

    // 400 Bad Request Exception will be throw if the field is not an integer
    var result = db.increment("Collection1", "id1", "/name", 1, "Users");
    
```


### Expression in filter

```java
    var cond = Condition.filter(
      "$EXPRESSION", "c.age / 10 > ARRAY_LENGTH(c.skills)",
      "$EXPRESSION 2", "MIN(c['term-test']['scores']) > 60"
    );
    var users = db.find("Collection1", cond).toList(User.class);
```



### Cross-partition queries

```java
    // simple query
    var cond = Condition.filter("id", "M001").crossPartition(true);
    // when crossPartition is set to true, the partition filter will be ignored.
    var children = db.find(coll, cond);


    // aggregate query with cross-partition
    // This is current a limitation that you cannot write aggregate functions when using cross-partition. This will be resolved in later version.
    var aggregate = Aggregate.function("COUNT(1) as facetCount").groupBy("_partition");
    var cond = Condition.filter().crossPartition(true);
    var result = db.aggregate("Collection1", aggregate, cond);

    // only works for cosmosdb
    // !! not supported for mongodb/postgres !!
```



### Raw SQL queries

```java
    // use raw sql for a complete query
    var queryText = "SELECT c.gender, c.grade\n" + 
    "    FROM Families f\n" + 
    "    JOIN c IN f.children WHERE f.address.state = @state ORDER BY f.id ASC";

        var params = new SqlParameterCollection(new SqlParameter("@state", "NY"));

        var cond = Condition.rawSql(queryText, params);
        var children = db.find(coll, cond, partition);

    // use raw sql as a where condition
    var cond = Condition.filter(SubConditionType.AND, List.of(
      Condition.filter("gender", "female"), 
      Condition.rawSql("1=1"));

    // use raw sql as a where condition with params
    var params =  new SqlParameterCollection(new SqlParameter("@state", "%NY%"));

    var cond = Condition.filter(
      "$AND", 
      List.of(
        Condition.filter("gender", "female"), 
        Condition.rawSql("c.state LIKE @state", params)
      ),
      "$AND another", // name it $AND xxx in order to avoid the same key to a previous $AND
      List.of(
        Condition.filter("age > ", "22"), 
        Condition.rawSql("c.address != \"\" ")
      )
     );      

    db.find("Collection1", cond, "Partition1");
                                
    // only works for cosmosdb
    // !! not supported for mongodb/postgres !!
```



### Join queries

```java
    var cond = Condition.filter(
      "id", "id010", // id equal to 'id010'
      "lastName", "Banks", // last name equal to Banks
      "firstName !=", "Andy", // not equal
      "parents.firstName", "Tom", // parent is a array which will be join
      "$OR", List.of( // add an OR sub condition
        Condition.filter("parents.lastName", "Jones"),  // subquery's fields/order/offset/limit will be ignored
        Condition.filter("organization.id", "executive_committee")
      ),
      "$AND", List.of(// add an AND sub condition
        Condition.filter("parents.firstName", "Tom"),  
        Condition.filter("city", "Tokyo")
      ),
      "$NOT", Map.of("parents.lastName CONTAINS", "Willington"), // A negative query using $NOT
    )
    .fields("id", "lastName", "age", "organization.name") // select certain fields
    .join("parents") // the part which you want  to join
    .returnAllSubArray(false) // If select false, the result will filter the sub array which is not matched join condition. Default value is true.
    .sort("lastName", "ASC") //optional sort
    .offset(0) //optional offset
    .limit(100); //optional limit

    var users = db.find("Collection1", cond).toList(User.class);
```



### MongoDB support

```
// for mongodb (local). replicaSet is a must because we enable transaction features

var cosmos = new CosmosBuilder().withDatabaseType("mongodb")
 .withConnectionString("mongodb://localhost:27017/?replicaSet=rs0"))
                .build();
var db = cosmos.getDatabase("Database1");

// you can use db instance as the same way as you are using cosmosdb
db.upsert("Database1", new User("id011","Tom","Banks"), "Collection1");

// for mongodb atlas
var cosmos = new CosmosBuilder().withDatabaseType("mongodb")
 .withConnectionString("mongodb+srv://aa:bb@xx-mongo.yy.mongodb.net/"))
                .build();
                
// for cosmosdb
var cosmos = new CosmosBuilder().withDatabaseType("cosmosdb")
 .withConnectionString("https://xxx:443/;AccountKey=yyy==;"))
                .build();

```

### PostgreSQL support

```
// for postgres. pg_cron extension is a must because we use this to implement TTL(time to live) feature.

var cosmos = new CosmosBuilder().withDatabaseType("postgres")
 .withConnectionString("jdbc:postgresql://localhost:5432/postgres?user=postgres&password=postgres"))
                .build();
var db = cosmos.getDatabase("Database1");

// you can use db instance as the same way as you are using cosmosdb
db.upsert("Database1", new User("id011","Tom","Banks"), "Collection1");
                
```

String values are passed to the database without removing U+0000 (NUL). PostgreSQL rejects real NUL
in `jsonb`, so a write containing it fails. Literal text such as `\u0000` (a backslash followed by
`u0000`), line breaks, carriage returns, and tabs are preserved.


### Client lifecycle and graceful shutdown

All database types register a JVM shutdown hook by default. Applications that manage
their own shutdown order can disable it and close the client after all tasks,
cleanup and final database writes have completed:

```java
var cosmos = new CosmosBuilder()
    .withDatabaseType(dbType)
    .withConnectionString(connectionString)
    .withRegisterShutdownHook(false)
    .build();

// After database-dependent work has finished:
cosmos.closeClient();
```

See [Client lifecycle](docs/client-lifecycle.md) for concurrent closing, failure
handling and application responsibilities.

### PostgreSQL HikariCP settings

```java
import io.github.thunderz99.cosmos.impl.postgres.dto.PostgresHikariOptions;

var hikariOptions = new PostgresHikariOptions()
    .withMaximumPoolSize(30)
    .withMinimumIdle(5)
    .withConnectionTimeoutMs(30_000)
    .withIdleTimeoutMs(120_000)
    .withMaxLifetimeMs(600_000)
    .withValidationTimeoutMs(5_000)
    .withPoolName("java-cosmos-pool")
    // Optional: pass raw Hikari properties for minor/future settings
    .withHikariProperty("initializationFailTimeout", "-1")
    .withHikariProperty("leakDetectionThreshold", "30000");

var cosmos = new CosmosBuilder()
    .withDatabaseType("postgres")
    .withConnectionString("jdbc:postgresql://localhost:5432/postgres?user=postgres&password=postgres")
    // quick entrypoint for common tuning
    .withHikariMaximumPoolSize(30)
    // optional: typed + raw custom settings
    .withCustomHikariSettings(hikariOptions)
    .build();
```

### PostgreSQL initialization lock timeout

Table and index initialization waits for a transaction-level advisory lock before checking again
whether another client created the object. The default lock wait timeout is **30 seconds**.
To choose a different value for a PostgreSQL client, set a positive number of milliseconds:

```java
var cosmos = (PostgresImpl) new CosmosBuilder()
    .withDatabaseType("postgres")
    .withConnectionString(postgresConnectionString)
    .withPostgresInitializationLockTimeoutMs(10_000)
    .build();
```

The client setting is used by `PostgresDatabaseImpl.createTableIfNotExists`. Code that calls
`TableUtil` directly can pass the same value to its timeout overloads. Existing calls without
the extra argument continue to use the 30-second default:

```java
try (var conn = cosmos.getDataSource().getConnection()) {
    TableUtil.createTableIfNotExists(
        conn, schemaName, tableName, cosmos.getInitializationLockTimeoutMs());
    TableUtil.createIndexIfNotExist4MultiFields(
        conn, schemaName, tableName, indexFields, indexOption,
        cosmos.getInitializationLockTimeoutMs());
}
```

For ordinary index creation, the timeout is set with PostgreSQL `SET LOCAL` inside each initialization transaction. It
expires on commit or rollback and does not change the pooled connection's session setting.
It limits **each lock acquisition**, including locks needed by index DDL; it is not a total
transaction or connection-pool wait deadline. If a lock wait times out, initialization rolls
back and the SQL exception is passed to the caller. No automatic retry is performed.

### PostgreSQL typed index creation

For PostgreSQL, java-cosmos automatically creates a default `GIN(data)` index when a table is created.
If you need a field-level expression index such as `USING GIN ((data->'targetIdList'))`, you can create it with the typed `TableUtil` API.

```java
import io.github.thunderz99.cosmos.impl.postgres.PostgresImpl;
import io.github.thunderz99.cosmos.impl.postgres.dto.IndexOption;
import io.github.thunderz99.cosmos.impl.postgres.dto.PGIndexField;
import io.github.thunderz99.cosmos.impl.postgres.util.TableUtil;

try (var conn = ((PostgresImpl) cosmos).getDataSource().getConnection()) {
    TableUtil.createIndexIfNotExist4SingleField(
            conn,
            "Database1",
            "Collection1",
            new PGIndexField("targetIdList"),
            new IndexOption().gin()
    );
}
```

Notes:

* `new IndexOption()` keeps the previous default behavior and creates a `BTREE` index.
* `new IndexOption().gin()` creates a PostgreSQL expression `GIN` index for a single JSON field.
* `GIN` currently supports single-field typed indexes only.
* `unique + GIN` is not supported.
* `GIN` typed indexes use the JSONB expression directly, so `fieldType(...)` casts are not supported in this mode.

### Optional PostgreSQL concurrent index creation

`IndexOption.concurrently` defaults to `false`; omitting it or using `.concurrently(false)`
keeps ordinary index creation. To allow writes during a build on an existing table, opt in:

```java
try (var conn = ((PostgresImpl) cosmos).getDataSource().getConnection()) {
    // Requires autoCommit=true and the same PostgreSQL session for the entire call.
    TableUtil.createIndexIfNotExist4SingleField(
            conn, "Database1", "Collection1", new PGIndexField("targetIdList"),
            new IndexOption().gin().concurrently(true));

    TableUtil.createIndexIfNotExist4MultiFields(
            conn, "Database1", "Collection1",
            List.of(new PGIndexField("departmentId"), new PGIndexField("employeeId")),
            IndexOption.unique(true).concurrently(true));
}
```

The single-field, composite-field, and deprecated `createIndexIfNotExists` APIs honor the
option. Index names, expressions, types, uniqueness and supported BTREE/GIN combinations
are unchanged. This option does not configure the raw SQL API or automatic table indexes.

* PostgreSQL forbids `CREATE INDEX CONCURRENTLY` inside a transaction block. The method
  rejects `autoCommit=false` with SQLSTATE `25001`, including when the index already exists;
  it never commits or rolls back the caller's transaction. Obtain a separate connection
  outside application transactions and do not issue manual `BEGIN` on it.
* A session-level advisory lock coordinates creators of the same index, including ordinary
  typed index creators. Use a direct connection or session pooling. PgBouncer transaction
  or statement pooling is unsupported because the session lock and settings must stay on
  the same server connection throughout the call.
* Ordinary typed index creation with `autoCommit=false` fails immediately with SQLSTATE
  `55P03` if the advisory lock is busy, following its existing rollback-on-failure behavior.
  Waiting inside that transaction could deadlock a concurrent builder. Use `autoCommit=true`
  outside caller transactions when lock waiting is needed.
* The timeout overload (30 seconds by default) applies to each lock acquisition, including
  the advisory lock and index DDL. Concurrent creation temporarily changes the session's
  `lock_timeout` and restores its previous value, releasing the advisory lock on success,
  skip, or failure. Cleanup errors are propagated; a connection whose cleanup fails is
  aborted to prevent pool reuse. There is no automatic retry.
* Errors from the build are propagated. A failed concurrent build can leave an `INVALID`
  index. Both ordinary and concurrent `IndexOption` APIs reject an existing invalid index
  with SQLSTATE `55000`, rather than treating its name as a successful build. Inspect the
  failure and fix its cause (for example, duplicate values), then explicitly drop the index
  outside a transaction and retry, or use PostgreSQL's `REINDEX INDEX CONCURRENTLY` where
  applicable. The library does not automatically drop or repair indexes.

```sql
-- Use the exact quoted schema/index name from the error, after investigating the failure.
DROP INDEX CONCURRENTLY "Database1"."idx_Collection1_targetIdList_1";
```

Concurrent creation is synchronous: the call waits for PostgreSQL to finish, and can wait
for existing writers or older transactions. It may take longer and use more resources than
ordinary creation. Callers still schedule builds and limit task concurrency; PostgreSQL
permits only one concurrent build per table at a time. See the
[PostgreSQL concurrent index documentation](https://www.postgresql.org/docs/current/sql-createindex.html#SQL-CREATEINDEX-CONCURRENTLY)
for further restrictions and recovery details.

### $ELEM_MATCH queries to match fields in  array type field

Dealing with array types in json, we can do a query like this using rawSql to find a child whose grade greater than 5 and gender is "female".

```
// the document, contains an array field named "children"
{
  "_id": "WakefieldFamily",
  "id": "WakefieldFamily",
  "children": [
    {
      "familyName": "Merriam",
      "givenName": "Jesse",
      "gender": "female",
      "grade": 1,
      "pets": [
        {
          "givenName": "Goofy"
        },
        {
          "givenName": "Shadow"
        }
      ]
    },
    {
      "familyName": "Miller",
      "givenName": "Lisa",
      "gender": "female",
      "grade": 8
    }
  ],
  "address": {
    "state": "NY",
    "county": "Manhattan",
    "city": "NY"
  },
  "_partition": "Families"
}

```

```
// Java code using rawSQL
var sql = """
SELECT * FROM c WHERE 
  EXISTS(SELECT VALUE children FROM children IN c["children"] 
    WHERE (children.grade > 5) AND (children.gender = "female")
  )
""";

var cond = Condition.rawSql(sql);
var result = db.find("Collection1", cond);

```

We do not support rawSql in mongodb, so we introduce a $ELEM_MATCH filter to achieve this. We can use $ELEM_MATCH for cosmosdb / mongodb / postgresql in a consistent usage.

```
// the mongosh is:
db.Families.find({
  "children": {
    "$elemMatch": {
      "grade": { "$gt": 5 },
      "gender": { "$eq": "female" }
     }
  }
});
```

```
// Java code is:
// This works for cosmosdb / mongodb / postgresql
var cond = Condition.filter("$ELEM_MATCH", Map.of("children.grade >", 5, "children.gender =" "female")).join(Set.of("children"));
var result = db.find("Collection1", cond);
```



## Reference

This library is built based on the official Azure Cosmos DB Java SDK v4, the offical MongoDB Java SDK, and the offical PostgreSQL JDBC Driver.

* https://learn.microsoft.com/en-us/azure/cosmos-db/nosql/sdk-java-v4
* https://www.mongodb.com/docs/drivers/java/sync/current/
* https://jdbc.postgresql.org/
