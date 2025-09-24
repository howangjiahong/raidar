package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public class InStringHandler extends AbstractExpressionHandler {

	@Override
	public String getHandlerName() {
		return "IN_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(rigthValues==null||rigthValues.length<=0){
			return false;
		}
		if(leftValues==null||leftValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		if(leftValue==null){
			leftValue="";
		}
		for(String rightValue:rigthValues){
			if(leftValue.equals(rightValue)){
				return true;
			}
		}
		return false;
	}

}