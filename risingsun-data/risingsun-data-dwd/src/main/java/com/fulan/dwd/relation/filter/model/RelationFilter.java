package com.fulan.dwd.relation.filter.model;


import com.fulan.core.base.model.BaseModel;

public class RelationFilter extends BaseModel {

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	private String expression;
	private String leftValue;
	private String rightValue[];
	private String optationType;
	public String getExpression() {
		return expression;
	}
	public void setExpression(String expression) {
		this.expression = expression;
	}
	public String getLeftValue() {
		return leftValue;
	}
	public void setLeftValue(String leftValue) {
		this.leftValue = leftValue;
	}

	public String[] getRightValue() {
		return rightValue;
	}
	public void setRightValue(String[] rightValue) {
		this.rightValue = rightValue;
	}
	public String getOptationType() {
		return optationType;
	}
	public void setOptationType(String optationType) {
		this.optationType = optationType;
	}
	
	
	
	
}
