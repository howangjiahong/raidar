package com.fulan.dwd.json.filter.service;


import com.fulan.ods.source.config.model.Expression;

public interface ExpressionHandler {
	public boolean execute(Expression expression, String[] leftValues, String[] rigthValues);
	public String getHandlerName();
}
