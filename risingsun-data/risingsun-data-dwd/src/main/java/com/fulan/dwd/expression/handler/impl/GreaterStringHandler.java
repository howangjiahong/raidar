package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public class GreaterStringHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		return "GREATER_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		String rightValue=rigthValues[0];
		if(rightValue.toUpperCase().equals("NULL")){
			if(leftValue!=null&&!leftValue.trim().equals("")){
				return true;
			}
		}
		else{
			if(leftValue==null||leftValue.compareTo(rightValue)<=0)
			{
				return false;
			}
		}
		return true;
	}
}