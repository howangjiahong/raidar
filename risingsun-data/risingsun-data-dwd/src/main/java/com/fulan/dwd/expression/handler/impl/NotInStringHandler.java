package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public class NotInStringHandler  extends AbstractExpressionHandler {

	@Override
	public String getHandlerName() {
		return "NOTIN_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		if(rigthValues==null||rigthValues.length<=0){
			return false;
		}
		if(leftValues==null||leftValues.length<=0){
			return false;
		}
		for(String rightValue:rigthValues){
			if(leftValue.equals(rightValue)){
				return false;
			}
		}
		return true;
	}

}
