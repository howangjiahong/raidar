package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.cache.ConfigCache;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 依赖对象,分为强依赖和弱依赖 使用的时候先找强依赖，如果没有强依赖的再找弱依赖，找不到也可以入库 如果有强依赖需要所有的强依赖都找到后方可入库
 * 
 * @author Kim
 *
 */
public class RelationClassifycation extends BaseModel {
	
	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	private SourcePrimaryTable sourcePrimaryTable; // 主表信息

	private List<Relation> requiredRelation; // 强依赖

	private List<Relation> choiceRelation; // 弱依赖
	
	private List<Relation> allRelations = new ArrayList<Relation>();
	private Map<String,Relation> allRelationMap = new LinkedHashMap<>();
	private Map<String,Relation> allReqRelationMap = new LinkedHashMap<>();
	private Map<String,Relation> allChoiceRelationMap = new LinkedHashMap<>();
	
	/**
	 * 通过系统号+源系统表名获取该表在该目标表内的所有别名
	 * @param systemCode
	 * @param sourceTableName
	 * @return
	 */
	public Map<String,Relation> getRelationBySourceTableName(
			String systemCode,String sourceTableName){
		return null;
	}
	/**
	 * 通过系统号+源系统表名获取该表需要的关系表集合（内连接）
	 * @param relation
	 * @return
	 */
	public List<Relation> getRequiredRelationsBySourceTableName(
			Relation relation){
		return null;
	}
	
	public List<Relation> getChoiceRelationsBySourceTableName(
			Relation relation){
		return null;
	}

	/**
	 * 通过目标表表名给需要接入的源表依赖分组
	 * 
	 * @param targetTableName
	 */
	public RelationClassifycation(String targetTableName) {
		 TargetTableInfo targetTableInfo =
		 ConfigCache.getTargetTableInfo(targetTableName);

		 List<Relation> relations = targetTableInfo.getRelations();
//		 ConfigCache.getSourceRelations(targetTableInfo.getSourceSystem(), targetTableName, targetTableInfo.getOrder());
		 requiredRelation = new ArrayList<>();
		 choiceRelation = new ArrayList<>();
		 sourcePrimaryTable = targetTableInfo.getSourcePrimaryTable();
		 
		 this.allRelationMap.put(sourcePrimaryTable.getAlias(),
				 this.getPrimaryTableRelation());
		 this.allReqRelationMap.put(sourcePrimaryTable.getAlias(), 
				 this.getPrimaryTableRelation());
		
		 if (relations != null) {
			// 判断如果是强依赖就放到强依赖集合
			 for (Relation relation : relations){
				 this.allRelationMap.put(relation.getAlias(), relation);
				 this.allRelations.add(relation);
				 if (relation.getRelationType() == JoinTypeEnum.INNER){
					 requiredRelation.add(relation);
					 this.allReqRelationMap.put(relation.getAlias(), relation);
				 }else{
					 choiceRelation.add(relation);
					 this.allChoiceRelationMap.put(relation.getAlias(), relation);
				 }
			 }
		 }
	}

	/**
	 * 得到主表的relation对象
	 * @return
	 */
	private Relation getPrimaryTableRelation() {
		
		if(this.allRelations.size() > 0){
			Relation firstRelation = this.allRelations.get(0);
			return firstRelation;
		}
		return null;
	}
	public List<Relation> getRequiredRelation() {
		return requiredRelation;
	}

	public List<Relation> getChoicedRelation() {
		return choiceRelation;
	}

	public SourcePrimaryTable getSourcePrimaryTable() {
		return sourcePrimaryTable;
	}
}
