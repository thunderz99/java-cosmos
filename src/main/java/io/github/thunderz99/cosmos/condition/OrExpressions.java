package io.github.thunderz99.cosmos.condition;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import io.github.thunderz99.cosmos.dto.CosmosSqlParameter;
import io.github.thunderz99.cosmos.dto.CosmosSqlQuerySpec;

/**
 * Expressions like "firstName OR lastName STARTSWITH" : "H"
 *
 * @author zhang.lei
 *
 */
public class OrExpressions implements Expression {

	public List<SimpleExpression> simpleExps = new ArrayList<>();

	public OrExpressions() {
	}

	public OrExpressions(List<SimpleExpression> simpleExps, Object value) {
		this.simpleExps = simpleExps;
	}

    public OrExpressions(String key, Object value) {
        var keys = key.split(" OR ");

        if (keys == null || keys.length == 0) {
            return;
        }
        this.simpleExps = List.of(keys).stream().map(k -> new SimpleExpression(k, value)).collect(Collectors.toList());
    }

    public OrExpressions(String key, Object value, String operator) {
        var keys = key.split(" OR ");

        if (keys == null || keys.length == 0) {
            return;
        }
        this.simpleExps = List.of(keys).stream().map(k -> new SimpleExpression(k, value, operator))
                .collect(Collectors.toList());
    }

    @Override
    public CosmosSqlQuerySpec toQuerySpec(AtomicInteger paramIndex, String selectAlias) {
        return toQuerySpec(paramIndex, selectAlias, UnaryOperator.identity());
    }

    /** Formats each OR branch independently before combining them. */
    CosmosSqlQuerySpec toQuerySpec(AtomicInteger paramIndex, String selectAlias, UnaryOperator<String> formatPredicate) {
        if (simpleExps == null || simpleExps.isEmpty()) {
            return new CosmosSqlQuerySpec();
        }

        var params = new ArrayList<CosmosSqlParameter>();
        var predicates = new ArrayList<String>();
        for (var expression : simpleExps) {
            var spec = expression.toQuerySpec(paramIndex, selectAlias);
            params.addAll(spec.getParameters());
            predicates.add(formatPredicate.apply(spec.getQueryText()));
        }

        return new CosmosSqlQuerySpec(" (" + String.join(" OR", predicates) + " )", params);
    }

}
