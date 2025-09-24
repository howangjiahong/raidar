package com.fulan.dwd.json.model;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * 主表表名(每一个sql关联查询的第一个主表)
 * relationCondition       与此表有关的关联信息
 * joinType                与主表的关联关系
 * tableName               SYS0003.MAX_POLICY
 * slaveTableName    null
 * slaveTableAlias   null
 * simplePrimaryTableName   MAX_POLICY
 * primaryTableSystem       SYS0003
 * simpleSlaveTableName null
 * slaveTableSystem     null
 * filter
 * isSource
 * exceptAlias
 * alias
 *
 * @author Kim
 */
public class SourcePrimaryTable extends BaseModel {

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	
	private List<RelationCondition> relationCondition = new ArrayList<RelationCondition>();
	
	private JoinTypeEnum joinType = JoinTypeEnum.INNER;
	
	private String tableName; // 表名

	private String slaveTableName;	//从表表名
	
	private String slaveTableAlias;	//从表别名
	
	private String simplePrimaryTableName;	
	private String primaryTableSystem;	
	private String simpleSlaveTableName;	
	private String slaveTableSystem;	
	private Condition filter;
	//主表中也配置source功能，如果是source==false，则不进行查找
	private boolean isSource = true;
	
	public boolean isSource() {
		return isSource;
	}

	public void setSource(boolean isSource) {
		this.isSource = isSource;
	}
	
	private String [] exceptAlias = new String[0];
	
	private String alias; // 别名

	public JoinTypeEnum getJoinType() {
		return joinType;
	}
	
	public boolean isExcept(String alias){
		if(this.exceptAlias != null && this.exceptAlias.length !=0){
			for(String item:this.exceptAlias){
				if(StringUtils.equals(item, alias)){
					return true;
				}
			}
		}
		return false;
	}

	public String[] getExceptAlias() {
		return exceptAlias;
	}



	public void setExceptAlias(String[] exceptAlias) {
		this.exceptAlias = exceptAlias;
	}



	public void setJoinType(JoinTypeEnum joinType) {
		this.joinType = joinType;
	}

	public List<RelationCondition> getRelationCondition() {
		if(relationCondition==null){
			relationCondition=new ArrayList<RelationCondition>();
		}
		return relationCondition;
	}

	public Condition getFilter() {
		return filter;
	}

	public void setFilter(Condition filter) {
		this.filter = filter;
	}

	/**
	 * Default constructor
	 */
	public SourcePrimaryTable() {
	}

	public SourcePrimaryTable(String alias, String primaryTableName) {
		this.alias = alias;
		this.tableName = primaryTableName;
		setPrimaryTableInfo();
	}
	public String getSlaveTableAlias() {
		return slaveTableAlias;
	}

	public void setSlaveTableAlias(String slaveTableAlias) {
		this.slaveTableAlias = slaveTableAlias;
	}

	public String getAlias() {
		return alias;
	}

	public void setAlias(String alias) {
		this.alias = alias;
	}

	public String getTableName() {
		return tableName;
	}

	public void setTableName(String tableName) {
		this.tableName = tableName;
		setPrimaryTableInfo();
	}

	public String getSlaveTableName() {
		return slaveTableName;
	}

	public void setSlaveTableName(String slaveTableName) {
		this.slaveTableName = slaveTableName;
		setSlaveTableInfo();
	}
	
	//SYS0022.TableName
	private void setSlaveTableInfo() {
		String[] split = this.slaveTableName.split(Constants.SPLIT_PERIOD);
		
		this.slaveTableSystem = split[0];
		this.simpleSlaveTableName = split[1];
	}
	
	//SYS0022.TableName
	private void setPrimaryTableInfo() {
		if (tableName.indexOf(Constants.PERIOD) != -1) {
			String[] split = tableName.split(Constants.SPLIT_PERIOD);
			this.primaryTableSystem = split[0];
			this.simplePrimaryTableName = split[1];
		} else
			this.simplePrimaryTableName = tableName; //TODO
	}
	
	public String getPrimaryTableSystem() {
		return this.primaryTableSystem;
	}
	
	public String getSimplePrimaryTableName() {
		return this.simplePrimaryTableName;
	}
	
	public String getSlaveTableSystem() {
		return this.slaveTableSystem;
	}
	
	public String getSimpleSlaveTableName() {
		return this.simpleSlaveTableName;
	}
}
