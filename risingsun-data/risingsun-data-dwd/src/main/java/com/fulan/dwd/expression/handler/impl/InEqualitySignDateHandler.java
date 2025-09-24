package com.fulan.dwd.expression.handler.impl;

import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

import java.util.Date;

public class InEqualitySignDateHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		//<>
		return "INEQUALITYSIGN_Date";
	}

	@Override
	public boolean executeHandlerMethod(Expression expression, String[] leftValues, String[] rigthValues) {
		if(leftValues==null||leftValues.length<=0||rigthValues==null||rigthValues.length<=0){
			return false;
		}
		String leftValue=leftValues[0];
		String rightValue=rigthValues[0];
		String paramFormat=expression.getFormatter();
		if(paramFormat==null||paramFormat.trim().equals("")){
			paramFormat= DateUtil.YYYYMMDDHHMMSS_FORMAT;
		}
		if(rightValue.equals("")||rightValue.toUpperCase().equals("NULL")){
			if(leftValue!=null&&!leftValue.trim().equals("")){
				return true;
			}
		}
		else{
			Date leftF=DateUtil.StringTodate(leftValue,paramFormat);
			Date rigthF=DateUtil.StringTodate(rightValue,paramFormat);
			if(leftF==null||rigthF==null){
				return false;
			}
			if(leftF.compareTo(rigthF)!=0){
				return true;
			}
		}
		return false;
	}
}
