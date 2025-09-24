package com.fulan.dwd.json.model;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.json.enumeration.ConditionTypeEnum;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

/**
 * 条件上下文
 * @author Administrator
 */
public class ConditionContext extends BaseModel {
	private static final long serialVersionUID = 1L;


	/**
	 *  条件类型(group、simple)
	 */
	private ConditionTypeEnum conditionType;

	/**
	 *条件上下文,根据条件类型转换相应的上下文-可能是个括号,里面又是个条件组
	 */
	private String conditionContext; 
	
	private SimpleConditionContext simpleConditionContext;//根节点
	
	private Condition childCondition;//子条件集
	
	public Condition getChildCondition() {
		return childCondition;
	}

	public SimpleConditionContext getSimpleConditionContext() {
		return simpleConditionContext;
	}

	private void setSimpleConditionContext(SimpleConditionContext simpleConditionContext) {
		this.simpleConditionContext = simpleConditionContext;
	}

	public ConditionTypeEnum getConditionType() {
		return conditionType;
	}

	public void setConditionType(String conditionType) {
		this.conditionType = ConditionTypeEnum.getConditionTypeEnum(conditionType);
		if (this.conditionType != null && StringUtils.isNotBlank(this.conditionContext))
			setChild();
	}

	public String getConditionContext() {
		return conditionContext;
	}

	/**
	 * 如果是个对象就是child, 如果是个simple就没有child
	 * @param conditionContext
	 */
	public void setConditionContext(String conditionContext) {
		this.conditionContext = conditionContext;
		if (this.conditionType != null && StringUtils.isNotBlank(conditionContext)) 
			setChild();
	}
	
	/**
	 * gourp的情况下设置子条件
	 */
	private void setChild() {
		if (this.conditionType == ConditionTypeEnum.SIMPLE)
			setSimpleConditionContext(JSON.parseObject(conditionContext, SimpleConditionContext.class));
		else if (this.conditionType == ConditionTypeEnum.GROUP) {
			// 如果是简单类型，直接转换成对象set,如果是group类型就递归 SimpleConditionContext
			Condition childCondition = JSON.parseObject(conditionContext, Condition.class);
			List<ConditionContext> conditionList = childCondition.getConditionList();
			for (ConditionContext childConditionContext : conditionList) {
				this.childCondition = childCondition;
				childConditionContext.setConditionContext(childConditionContext.getConditionContext());
			}
		}
	}
}