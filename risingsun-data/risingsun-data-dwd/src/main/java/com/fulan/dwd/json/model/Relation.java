package com.fulan.dwd.json.model;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.json.utils.ParamAnalysis;

public class Relation extends BaseModel {

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	private String sourceTableName; // 源表名名称 SYS0021.MONEYSCH

	private JoinTypeEnum relationType; // 关系类型(inner、left、right)

	private String alias; // 别名

	private Condition on ; // 关联表里面的on条件
	
	private boolean isSource = true;

	public boolean isFind() {
		return isFind;
	}

	public void setFind(boolean find) {
		isFind = find;
	}

	private boolean isFind=true;

	private String [] exceptAlias = new String [0];

	
	public String[] getExceptAlias() {
		return exceptAlias;
	}

	public void setExceptAlias(String[] exceptAlias) {
		this.exceptAlias = exceptAlias;
	}

	public boolean isSource() {
		return isSource;
	}

	public void setSource(boolean isSource) {
		this.isSource = isSource;
	}


	/**
	 * 过滤条件
	 */
	private Condition filter;// 过滤条件

	public String getRelationSrcSourceTableName() {
		if(on != null && on.getConditionList()!=null && !on.getConditionList().isEmpty()){
			for (ConditionContext c : on.getConditionList()) {
				String left = c.getSimpleConditionContext().getLeftCondition();
				left = (String) ParamAnalysis.conditionAnalysis(left).getValue();
				String[] alias = left.split(Constants.ALIAS_TABLE_SEG_SYMBOL);
				if (!alias[0].equals(this.alias)) {
					return alias[0];
				}
	
				String right = c.getSimpleConditionContext().getRightCondition();
				right = (String) ParamAnalysis.conditionAnalysis(right).getValue();
				String[] aliasRight = right.split(Constants.ALIAS_TABLE_SEG_SYMBOL);
				if (!aliasRight[0].equals(this.alias)) {
					return aliasRight[0];
				}
			}
		}
		throw new RuntimeException("error");
		
	}

	public Condition getOn() {
		return on;
	}

	public void setOn(Condition on) {
		this.on = on;
	}

	public String getSourceTableName() {
		return sourceTableName;
	}

	public void setSourceTableName(String sourceTableName) {
		this.sourceTableName = sourceTableName;
	}

	public JoinTypeEnum getRelationType() {
		return relationType;
	}

	public void setRelationType(String relationType) {
		this.relationType = JoinTypeEnum.getJoinTypeEnum(relationType);
	}

	public String getAlias() {
		return alias;
	}

	public void setAlias(String alias) {
		this.alias = alias;
	}

	public Condition getFilter() {
		return filter;
	}

	public void setFilter(Condition filter) {
		this.filter = filter;
	}

	public String getSourceTableSystem() {
		return this.sourceTableName.split(Constants.ALIAS_TABLE_SEG_SYMBOL)[0];
	}

	public String getSimpleSourceTableName() {
		return this.sourceTableName.split(Constants.ALIAS_TABLE_SEG_SYMBOL)[1];
	}
}
