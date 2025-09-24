package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

/**
 * 不等于字符串比较
 * @author Administrator
 *
 */
public class InEqualitySignStringHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		return "INEQUALITYSIGN_String";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		if(leftValue==null){
			leftValue="";
		}
		String rightValue=rigthValues[0];
		return !leftValue.equals(rightValue);
//		if(rightValue.toUpperCase().equals("NULL")){
//			if(leftValue!=null&&!leftValue.trim().equals("")){
//				return false;
//			}
//		}
//		else{
//			if(leftValue==null||leftValue.compareTo(rightValue)==0)
//			{
//				return false;
//			}
//		}
//		return true;
	}
}
