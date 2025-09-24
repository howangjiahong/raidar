package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;

import java.util.List;

/**
 * 条件对象(每一个对象代表一个join或者where后面的条件)
 * @author Kim
 */
public class Condition extends BaseModel {

    /**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	/**
     * Default constructor
     */

    /**
     * //条件操作符(and、on、or等sql支持的连接符)
     */
    private OperatorSymbolEnum operatorSymbol;

    /**
     * //条件组的上下文列表
     */
    private List<ConditionContext> conditionList;

	public OperatorSymbolEnum getOperatorSymbol() {
		return operatorSymbol;
	}

	public void setOperatorSymbol(String operatorSymbol) {
		this.operatorSymbol = OperatorSymbolEnum.getOperatorSymbolEnum(operatorSymbol);
	}

	public List<ConditionContext> getConditionList() {
		return conditionList;
	}

	public void setConditionList(List<ConditionContext> conditionList) {
		this.conditionList = conditionList;
	}
}