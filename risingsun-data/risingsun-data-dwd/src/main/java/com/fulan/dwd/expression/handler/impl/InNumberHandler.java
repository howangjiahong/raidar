package com.fulan.dwd.expression.handler.impl;

import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

import java.math.BigDecimal;

public class InNumberHandler  extends AbstractExpressionHandler {

	@Override
	public String getHandlerName() {
		return "IN_Number";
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

		for(String rightValue:rigthValues){
//			Float leftF=StringUtil.stringToFloat(leftValue);
//			Float rigthF=StringUtil.stringToFloat(rightValue);
			BigDecimal leftF = new BigDecimal(leftValue);
			BigDecimal rigthF = new BigDecimal(rightValue);
			if(leftF.compareTo(rigthF)==0){
				return true;
			}
		}
		return false;
	}
}