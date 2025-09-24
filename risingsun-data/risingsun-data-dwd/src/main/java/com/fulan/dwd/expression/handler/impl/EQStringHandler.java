package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

public class EQStringHandler extends AbstractExpressionHandler {

	@Override
	public String getHandlerName() {
		return "EQ_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		String leftValue=leftValues[0];
		if(leftValue==null){
			leftValue="";
		}
		String rightValue=rigthValues[0];
		if(rightValue==null){
			rightValue="";
		}
		return leftValue.equals(rightValue);
//		if(rightValue.toUpperCase().equals("NULL")){
//			if(leftValue!=null&&!leftValue.trim().equals("")){
//				return false;
//			}
//		}
//		else{
//			if(leftValue==null||!leftValue.equals(rightValue))
//			{
//				return false;
//			}
//		}
//		return true;
	}

}
