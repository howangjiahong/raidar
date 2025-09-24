package com.fulan.dwd.json.model;


import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.ods.source.config.model.Expression;

/**
 * 叶子节点条件对象(例如 1 <> 2)
 */
public class SimpleConditionContext extends BaseModel {

    /**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	/**
     * Default constructor
     */

    private Object expression;
    private Expression expressionObj;			//表达式, 枚举类型
    
    private String leftCondition;		//左条件

    private String rightCondition;		//右条件
    
    private Parameter leftConditionParam;	//左条件对象
    
    private Parameter rightConditionParam;	//右条件对象

	public Parameter getLeftConditionParam() {
		return leftConditionParam;
	}
	
	public Parameter getRightConditionParam() {
		return rightConditionParam;
	}
	 
	public Object getExpression() {
		return expression;
	}

	public Expression getExpressionObj() {
		return expressionObj;
	}

	public void setExpressionObj(Expression expressionObj) {
		this.expressionObj = expressionObj;
	}

	public void setExpression(Object expression) {
		this.expression = expression;
		if (expression instanceof String) {
//			String str = (String) expression;
			this.expressionObj = new Expression();
			this.expressionObj.setExpressionType(this.expression.toString());
		//对象类型
		} else if (expression instanceof JSONObject) {
			this.expressionObj = JSONObject.parseObject(((JSONObject) expression).toJSONString(), Expression.class);
		}
	}

	public String getLeftCondition() {
		return leftCondition;
	}

	public void setLeftCondition(String leftCondition) {
		this.leftCondition = leftCondition;
		this.leftConditionParam = ParamAnalysis.conditionAnalysis(leftCondition);
	}

	public String getRightCondition() {
		return rightCondition;
	}

	public void setRightCondition(String rightCondition) {
		this.rightCondition = rightCondition;
		this.rightConditionParam = ParamAnalysis.conditionAnalysis(rightCondition);
	}

	@Override
	public String toString() {
		return "SimpleConditionContext [expression=" + expression
				+ ", leftCondition=" + leftCondition + ", rightCondition="
				+ rightCondition + ", leftConditionParam=" + leftConditionParam
				+ ", rightConditionParam=" + rightConditionParam + "]";
	}
	

}
