package com.fulan.ods.enumeration;

public enum ExpressionTypeEnum {
	EQ("="),
	LESS("<"),
	GREATER(">"),
	INEQUALITYSIGN("<>"),
	BETWEEN("between"),
	IN("in"),
	LIKE("like"),
	EXISTS("exists"),
	NOTIN("notIn");
	
	private String expression;
	
	public String getExpression() {
		return this.expression;
	}
	
	private ExpressionTypeEnum(String expression) {
		this.expression = expression;
	}
	
	public static ExpressionTypeEnum getexpressionEnum(String expression) {
		for (ExpressionTypeEnum expressionEnum : ExpressionTypeEnum.values())
			if (expressionEnum.getExpression().toLowerCase().equals(expression.toLowerCase()))
				return expressionEnum;
		return null;
	}
}
