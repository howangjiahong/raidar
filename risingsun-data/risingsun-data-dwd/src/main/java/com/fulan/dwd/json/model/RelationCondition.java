package com.fulan.dwd.json.model;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.json.enumeration.ConditionTypeEnum;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.ods.enumeration.ParamTypeEnum;

import java.util.Arrays;
import java.util.List;

public class RelationCondition extends BaseModel {

	/**
	 *
	 */
	private static final long serialVersionUID = 1L;

	private SourcePrimaryTable srcTable;

	private SourcePrimaryTable targetTable;

	private String[] primarySourceRecordColumns;		//主表属性列表
	private String[] slaveSourceRecordColumns;	//从表属性列表

	private JoinTypeEnum joinType;

	private Condition filter;//过滤条件

	private boolean isUsed = false;	//是否已经找过

	private TargetTableInfo targetTableInfo;//关系隶属于那个物理表JSON对象

	/**
	 * 获取下一级级的关系
	 * @return
	 */
	public List<RelationCondition> getChildRelationConditions() {
		return targetTable.getRelationCondition();
	}

	public RelationCondition(SourcePrimaryTable srcTable, SourcePrimaryTable targetTable, Relation relation, boolean reverse) {
		List<ConditionContext> conditionList = relation.getOn().getConditionList();
		this.targetTable = targetTable;
		this.srcTable = srcTable;
		this.filter = relation.getFilter();
		//如果relation是目标要找的表就取relation原有的类型,如果relation是源表,目标表过来找的时候一定要找到,所以是强关联
		if(!reverse)
			this.joinType = targetTable.getJoinType();
		else{
			if(targetTable.getJoinType() == JoinTypeEnum.LEFT){
				this.joinType = JoinTypeEnum.INNER;
			}else if(targetTable.getJoinType() == JoinTypeEnum.RIGHT){
				this.joinType = JoinTypeEnum.LEFT;
			}else{
				this.joinType = JoinTypeEnum.INNER;
			}

		}

		primarySourceRecordColumns = new String[conditionList.size()];
		slaveSourceRecordColumns = new String[conditionList.size()];

		/**
		 * 如果是简单类型
		 */
		for (int i = 0; i < conditionList.size(); i++) {
			ConditionContext conditionContext = conditionList.get(i);
			if (ConditionTypeEnum.SIMPLE == conditionContext.getConditionType()) {
				SimpleConditionContext simpleConditionContext = conditionContext.getSimpleConditionContext();
				Parameter leftCondition = ParamAnalysis.conditionAnalysis(simpleConditionContext.getLeftCondition());
				Parameter rightCondition = ParamAnalysis.conditionAnalysis(simpleConditionContext.getRightCondition());

				// 如果都是变量类型说明是关联条件
				if (leftCondition.getType() == ParamTypeEnum.VARIABLE
						&& rightCondition.getType() == ParamTypeEnum.VARIABLE) {

					// 组装条件对象,一个条件调用一次,根据条件类型如果是表关联并且找到别名
					String leftVariableStr = (String) leftCondition.getValue();
					String rightVariableStr = (String) rightCondition.getValue();

					// 直接切割,不做容错 t1.name
					String[] left = leftVariableStr.split(Constants.SPLIT_PERIOD);
					String[] right = rightVariableStr.split(Constants.SPLIT_PERIOD);

					if(left.length != 2 || right.length !=2){
						throw new BusinessException("JSONCONFIG-1001", new String[]{
								relation.getSourceTableName(),
								simpleConditionContext.getLeftCondition(),
								simpleConditionContext.getRightCondition()
						});
					}

					String leftConditionColumnName = left[1];
					String rightConditionColumnName = right[1];

					//第一次区分主从表就可以
//					if (i == 0)
//						setColumns(srcTable, left, right, relation);

					//如果左边是主表
					if (isPrimaryTable(srcTable, left[0])) {
						this.primarySourceRecordColumns[i] = leftConditionColumnName;
						this.slaveSourceRecordColumns[i] = rightConditionColumnName;
					} else {
						// 添加缓存 name 属性名 右边是主表
						this.slaveSourceRecordColumns[i] = leftConditionColumnName;
						this.primarySourceRecordColumns[i] = rightConditionColumnName;
					}
				}
			}
		}
	}

	public boolean isUsed() {
		return isUsed;
	}
	public void setUsed(boolean isUsed) {
		this.isUsed = isUsed;
	}
	public JoinTypeEnum getJoinType() {
		return joinType;
	}
	private boolean isPrimaryTable(SourcePrimaryTable sourcePrimaryTable, String leftConditionTableAlias) {
		return leftConditionTableAlias.equals(sourcePrimaryTable.getAlias());
	}
	public Condition getFilter() {
		return filter;
	}
	public String getPrimaryTableName() {
		return srcTable.getSimplePrimaryTableName();
	}
	public String getPrimaryTableSystem() {
		return srcTable.getPrimaryTableSystem();
	}
	public String getPrimaryTableAlias() {
		return srcTable.getAlias();
	}
	public String getSlaveTableSystem() {
		return targetTable.getPrimaryTableSystem();
	}
	public String getSlaveTableName() {
		return targetTable.getSimplePrimaryTableName();
	}
	public String getSlaveTableAlias() {
		return targetTable.getAlias();
	}
	public String[] getPrimarySourceRecordColumns() {
		return primarySourceRecordColumns;
	}
	public String[] getSlaveSourceRecordColumns() {
		return slaveSourceRecordColumns;
	}

	public SourcePrimaryTable getSrcTable() {
		return srcTable;
	}

	public void setSrcTable(SourcePrimaryTable srcTable) {
		this.srcTable = srcTable;
	}

	public SourcePrimaryTable getTargetTable() {
		return targetTable;
	}

	public void setTargetTable(SourcePrimaryTable targetTable) {
		this.targetTable = targetTable;
	}

	public TargetTableInfo getTargetTableInfo() {
		return targetTableInfo;
	}

	public void setTargetTableInfo(TargetTableInfo targetTableInfo) {
		this.targetTableInfo = targetTableInfo;
	}
	public void printPrimarySourceRecordColumns(){
		StringBuffer sb=new StringBuffer("");
		for(String str:primarySourceRecordColumns){
			sb.append(str);
			sb.append(",");
		}
		PrintLogUtil.println("primarySourceRecordColumns=="+sb.toString());
	}
	
	public void printSlaveSourceRecordColumns(){
		StringBuffer sb=new StringBuffer("");
		for(String str:slaveSourceRecordColumns){
			sb.append(str);
			sb.append(",");
		}
		PrintLogUtil.println("slaveSourceRecordColumns=="+sb.toString());
	}
	@Override
	public String toString() {
		return "RelationCondition [srcTable=" + srcTable + ", targetTable="
				+ targetTable + ", primarySourceRecordColumns="
				+ Arrays.toString(primarySourceRecordColumns)
				+ ", slaveSourceRecordColumns="
				+ Arrays.toString(slaveSourceRecordColumns) + ", joinType="
				+ joinType + ", filter=" + filter + ", isUsed=" + isUsed
				+ ", targetTableInfo=" + targetTableInfo + "]";
	}
	
	
}
