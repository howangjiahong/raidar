package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public class LikeStringHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		return "LIKE_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		String rightValue=rigthValues[0];
		if(rightValue==null||rightValue.trim().equals("")||rightValue.trim().toUpperCase().equals("NULL")){
			return false;
		}
		String tempValue=rightValue.replaceAll("%","");
		if(rightValue.startsWith("%")&&rightValue.endsWith("%")){
			if(leftValue.contains(tempValue)==false){
				return false;
			}
		}
		else if(rightValue.startsWith("%")){
			if(leftValue.endsWith(tempValue)==false){
				return false;
			}
		}
		else if(rightValue.endsWith("%")){
			if(leftValue.startsWith(tempValue)==false){
				return false;
			}
		}
		return true;
	}
}
