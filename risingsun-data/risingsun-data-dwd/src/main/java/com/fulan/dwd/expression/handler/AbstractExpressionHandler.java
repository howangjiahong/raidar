package com.fulan.dwd.expression.handler;

import com.fulan.dwd.json.filter.service.ExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public abstract class AbstractExpressionHandler implements ExpressionHandler {

	@Override
	public final boolean execute(Expression expression, String[] leftValues, String[] rightValues) {
		// TODO Auto-generated method stub
		return executeHandlerMethod(expression,leftValues,rightValues);
	}
 
	public abstract boolean executeHandlerMethod(Expression expression,String[] leftValues,String[] rightValues);
}
 