package com.fulan.dwd.expression.handler.impl;

import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.expression.handler.AbstractExpressionHandler;
import com.fulan.ods.source.config.model.Expression;

import java.util.Date;


public class EQDateHandler extends AbstractExpressionHandler {
	@Override
	public String getHandlerName() {
		return "EQ_Date";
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
		if(rightValue.toUpperCase().equals("NULL")||rightValue.trim().equals("")){
			if(leftValue==null||leftValue.trim().equals("")||leftValue.trim().toUpperCase().equals("NULL")){
				return true;
			}
		}
		else{
			Date leftF=DateUtil.StringTodate(leftValue,paramFormat);
			Date rigthF=DateUtil.StringTodate(rightValue,paramFormat);
			if(leftF==null||rigthF==null){
				return false;
			}
			if(leftF.compareTo(rigthF)==0){
				return true;
			}
		}
		return false;
	}
	
	public static void main(String[] args){
		EQDateHandler entity=new EQDateHandler();
		Expression expression=new Expression();
		expression.setDataType("Date");
		expression.setExpressionType("EQ");
		expression.setFormatter("yyyyMMddHHmmss");

		String[] leftValues={"20100102102525"};
		String[] rigthValues={"20100102102525"};
		boolean result=entity.executeHandlerMethod(expression,leftValues,rigthValues);
		PrintLogUtil.println((result));
	}
}
