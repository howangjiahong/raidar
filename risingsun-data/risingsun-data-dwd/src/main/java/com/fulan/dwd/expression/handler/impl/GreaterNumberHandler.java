package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

import java.math.BigDecimal;

public class GreaterNumberHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		return "GREATER_Number";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		String rightValue=rigthValues[0];
		if(rightValue.equals("")||rightValue.toUpperCase().equals("NULL")){
			if(leftValue!=null&&!leftValue.trim().equals("")){
				return true;
			}
		}
		else{
//			Float leftF=StringUtil.stringToFloat(leftValue);
//			Float rigthF=StringUtil.stringToFloat(rightValue);
			BigDecimal leftF = new BigDecimal(leftValue);
			BigDecimal rigthF = new BigDecimal(rightValue);
			if(leftF==null||rigthF==null){
				return false;
			}
			if(leftF.compareTo(rigthF)>0){
				return true;
			}
		}
		return false;
	}
}
