package com.fulan.dwd.relation.filter.service.impl;


import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;
import com.fulan.dwd.json.filter.service.SimpleParameterService;
import com.fulan.dwd.json.filter.service.impl.SimpleParameterServiceImpl;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.Relation;
import com.fulan.dwd.json.model.SimpleConditionContext;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.relation.filter.model.RelationFilter;
import com.fulan.dwd.relation.filter.service.PersistSourceRecordRelationFilter;
import com.fulan.ods.source.config.model.Expression;
import org.apache.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

public class PersistSourceReordRelationFilter implements PersistSourceRecordRelationFilter {
	private static Logger logger = Logger.getLogger(PersistSourceReordRelationFilter.class);
	Condition condition;
	SimpleParameterService simpleParameterService;
	public PersistSourceReordRelationFilter(Condition condition){
		this.condition = condition;
		simpleParameterService=new SimpleParameterServiceImpl();
	}
	/**
	 * 判断数据是否满足filter中的过滤条件，如果满足条件返回true,不满足条件返回false
	 * condition：为filter
	 */
	public List<RelationFilter> executeFilter(String sourceSystem,String tableName)
	{
		List<RelationFilter> listMap = new ArrayList<RelationFilter>();
		/**
		 * 1.将condition解析为el表达
		 *   1)处理每个SimpleConditionContext的计算结果
		 *   2)跟进json配置将SimpleConditionContext的计算结果拼接成el表达式 false && ( true || ( false && true ) )
		 * 2.计算el表达的最终结果为true还是false
		 */
		try
		{
			StringBuffer str=new StringBuffer("");
			listMap = dealConditionToEL(condition,str,sourceSystem,tableName);
		}
		catch(Exception ex){
			logger.error(ex.getMessage(), ex);
			PrintLogUtil.println(ex.getMessage());
			return null;
		}
		return listMap;
	}
	
	/**
	 * 将condition转换为EL表达式
	 * @param condition
	 * @param 
	 * @throws Exception 
	 */
	public List<RelationFilter> dealConditionToEL(Condition condition,StringBuffer str,String sourceSystem,String tableName) throws Exception
	{
		List<RelationFilter> listMap = new ArrayList<RelationFilter>();
		if(condition==null){
			return null;
		}
		OperatorSymbolEnum operatorType=condition.getOperatorSymbol();
		
		List<ConditionContext> conditionContexts=condition.getConditionList();
		if(conditionContexts==null||conditionContexts.size()<=0){
			return null;
		}
		for(int i=0;i<conditionContexts.size();i++)
		{
			RelationFilter relationFilter = new RelationFilter();
			ConditionContext conditionContext=conditionContexts.get(i);
			SimpleConditionContext simpleCondition=conditionContext.getSimpleConditionContext();
			if(simpleCondition!=null){
				
				Expression expression=simpleCondition.getExpressionObj();
				String leftCondition=simpleCondition.getLeftCondition();
				String rightCondition=simpleCondition.getRightCondition();
				if(leftCondition==null){
					throw new Exception("getSimpleConditionContextValue__"+sourceSystem+"_"+tableName+"_leftCondition is null");
				}
				if(rightCondition==null){
					throw new Exception("getSimpleConditionContextValue__"+sourceSystem+"_"+tableName+"_rightCondition is null");
				}
				/**
				 * a.name=b.name
				 * 获取a.name具体的值
				 * 获取b.name具体的值
				 */
				String [] leftValues=simpleParameterService.getParamValue(null, leftCondition);
				String [] rightValues=simpleParameterService.getParamValue(null, rightCondition);
				relationFilter.setExpression(expression.getExpressionType().getExpression());
				relationFilter.setLeftValue(leftValues[1]);
				relationFilter.setRightValue(rightValues);
				
			}
			if(i!=conditionContexts.size()-1){
				str.append(operatorType);
				str.append(" ");
				relationFilter.setOptationType(operatorType.getConditionType());
			}
			listMap.add(relationFilter);
		}
		return listMap;
	}
	 
	public static void test(String sourceSystem,String tableName){
		try
		{
			TargetTableInfo targetInfo= ConfigCache.getTargetTableInfo("SYS0003.CON_P_AUTO_POLICY.1");
			List<Relation> relations=targetInfo.getRelations();
			StringBuffer str=new StringBuffer("");
			if(relations==null||relations.size()<=0){
				return;
			}
			for(Relation relation:relations)
			{
				Condition condition=relation.getFilter();
				PersistSourceReordRelationFilter entity=new PersistSourceReordRelationFilter(condition);
				List<RelationFilter> listMap = entity.executeFilter(sourceSystem,tableName);
			}
		}
		catch(Exception ex){
			logger.error(ex.getMessage(), ex);
			PrintLogUtil.println(ex.getMessage());
		}
		
	}
	public static void main(String[] args){
		test("SYS0003","CON_P_AUTO_POLICY");
	}
}
