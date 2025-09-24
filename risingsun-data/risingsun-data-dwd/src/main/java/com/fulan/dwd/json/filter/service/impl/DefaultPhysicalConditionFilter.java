package com.fulan.dwd.json.filter.service.impl;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.constants.DwdConstants;
import com.fulan.dwd.json.filter.service.ExpressionHandler;
import com.fulan.dwd.json.filter.service.ExpressionHandlerFactory;
import com.fulan.dwd.json.filter.service.PhysicalConditionFilter;
import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.model.SimpleConditionContext;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.json.model.Relation;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.dwd.parameter.service.impl.ParameterServiceImpl;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.ExpressionTypeEnum;
import com.fulan.ods.enumeration.ParamTypeEnum;
import com.fulan.ods.source.config.model.Expression;

import org.apache.log4j.Logger;

import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;

import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class DefaultPhysicalConditionFilter implements PhysicalConditionFilter {
	private static Logger logger = Logger.getLogger(DefaultPhysicalConditionFilter.class);
	protected Condition condition;
	ParameterService parameterService;
	public static ScriptEngineManager manager;
	public static ScriptEngine engine;
	/**
	 * 生成原始的where条件字符串 用于异常定位
	 */
	protected StringBuffer conditionFinallyString=new StringBuffer("");
	/**
	 * 生成原始的where条件的值的字符串，用于异常定位
	 */
	protected StringBuffer conditionFinallyValueString=new StringBuffer("");
	private String expressionTypeEnumHandlerName="";
	static{
		manager = new ScriptEngineManager();
        engine = manager.getEngineByName("js");
	}
	public DefaultPhysicalConditionFilter(Condition condition){
		this.condition=condition;
		parameterService=new ParameterServiceImpl();
	}
	@Override
	public boolean executeFilter(PhysicalRecord record) {
		StringBuffer str=new StringBuffer("");
		/**
		 * 处理条件--重要
		 */
		dealConditionToEL(condition,str,record);
		if(str.toString().equals("")){
			return true;
		}
		
		String elString=str.toString().toLowerCase();
		String tempString=elString;
		elString=elString.replaceAll(" and "," && ");
		elString=elString.replaceAll(" or "," || ");
		boolean result=dealLogicalOperation(elString);
		/**
		 * YHP 2020-10-26 22:53
		 * 新增用于适配left数据在where中有过滤条件的场景
		 */
		getWhere(conditionFinallyString.toString(),tempString,record);
		return result;
	}
	
	private void getWhere(String whereInfo,String whereValue,PhysicalRecord physicalRecord) {
		if(StringUtil.isEmpty(whereInfo)){
			return;
		}
		if(StringUtil.isEmpty(whereValue)){
			return;
		}
		LinkedList<String> whereList=this.getWhereInfo(whereInfo);
		LinkedList<String> whereValueList=this.getWhereInfo(whereValue);
		if(whereList.size()!=whereValueList.size()){
			String[] arr={
					physicalRecord.getTableName(),
					physicalRecord.getRowkey(),
					whereInfo,
					whereValue
			};
			throw new BusinessException("PHYSICAL-ERROR-1018", arr);
		}
		Set<String> whereFailSourceAlias=new HashSet<String>();
		for(int i=0;i<whereList.size();i++){
			String where=whereList.get(i);
			String whereValueStr=whereValueList.get(i);
			if(where.indexOf(".")>0){
				String[] arr=where.split("\\.");
				String alias=arr[0];
				if(whereValueStr.equals("false")){
					//map.put(alias, whereValueStr);
					whereFailSourceAlias.add(alias);
				}
			}
			else{
				continue;
			}
		}
		physicalRecord.setWhereFailSourceAlias(whereFailSourceAlias);
	}
	private LinkedList<String> getWhereInfo(String whereInfo){
		whereInfo=whereInfo.replaceAll("\\$\\$\\{", "\\$\\{");
		LinkedList<String> list=new LinkedList<String>();
		String[] whereArr=whereInfo.split(" and ");
		for(int i=0;i<whereArr.length;i++){
			String temp=whereArr[i].trim();
			temp=temp.trim();
			if(temp.contains("or")){
				temp=temp.replaceAll("\\(", "");
				temp=temp.replaceAll("\\)", "");
				String[] tempArr=temp.split(" or ");
				for(int x=0;x<tempArr.length;x++){
					String temp3=tempArr[x];
					temp3=temp3.trim();
					if(temp3.contains("{")){
						String temp4=temp3.substring(temp3.indexOf("{")+1, temp3.indexOf("}"));
						list.add(temp4);
					}
					else{
						list.add(temp3);
					}
				}
				continue;
			}
			if(temp.contains("{")){
				String temp3=temp.substring(temp.indexOf("{")+1, temp.indexOf("}"));
				list.add(temp3);
			}
			else{
				list.add(temp);
			}
		}
		return list;
	}
	@Override
	public boolean executeFilterNotExistCustId(PhysicalRecord record) {
		StringBuffer str=new StringBuffer("");
		dealConditionToELNotExistCustId(condition,str,record);
		if(str.toString().equals("")){
			return true;
		}
		String elString=str.toString().toLowerCase();
		elString=elString.replaceAll(" and "," && ");
		elString=elString.replaceAll(" or "," || ");
		boolean result=dealLogicalOperation(elString);
		return result;
	}
	/**
	 * 将condition转换为EL表达式
	 * @param condition
	 * @param 
	 */
	public void dealConditionToEL(Condition condition,StringBuffer str,PhysicalRecord record)
	{
		if(condition==null){
			return;
		}
		OperatorSymbolEnum operatorType=condition.getOperatorSymbol();

		List<ConditionContext> conditionContexts=condition.getConditionList();
		if(conditionContexts==null||conditionContexts.size()<=0){
			return;
		}
		for(int i=0;i<conditionContexts.size();i++)
		{
			ConditionContext conditionContext=conditionContexts.get(i);
			SimpleConditionContext simpleCondition=conditionContext.getSimpleConditionContext();
			if(simpleCondition!=null){
				/**
				 * 计算每个getSimpleConditionContextValue的结果
				 */
				boolean result=getSimpleConditionContextValue(simpleCondition,record);
				
				str.append(result);
				str.append(" ");
				
				/**
				 * 1、提取条件对应的表的别名
				 */
				String tableAlias=this.getConditionAttributionTableAlias(simpleCondition);
				/**
				 * YHP 2020-10-26
				 */
				if(result==false){
					
					/**
					 * 判断是否为left的表,如果非left表 结果为result
					 * 如果为left的表，判断是否没有关联上，如果关联上 结果为result,如果没有关联上，结果为true
					 */
					boolean isLeft=record.getPhysicTableConfig().whereAndLeft(tableAlias);
					if(isLeft){
						boolean tableAliasIsHold=record.aliasIsHold(tableAlias);
						String conditionType = operatorType.getConditionType();
						if(tableAliasIsHold==false){
							if("and".equals(conditionType)){
								result=true;
							}
						}
					}
					record.addSourceAliasWhereResult(tableAlias, result);
				}
				else{
					record.addSourceAliasWhereResult(tableAlias, result);
				}
			}

			if(conditionContext.getConditionType().toString().equals("GROUP")){
				str.append("(");
				str.append(" ");
				conditionFinallyString.append(" ( ");
				conditionFinallyValueString.append(" ( ");
			}
			
			Condition childCondition=conditionContext.getChildCondition();
			if(childCondition!=null){
				dealConditionToEL(childCondition,str,record);
			}
			if(conditionContext.getConditionType().toString().equals("GROUP")){
				str.append(")");
				str.append(" ");
				conditionFinallyString.append(" ) ");
				conditionFinallyValueString.append(" ) ");
			}
			// 修復 group 結尾沒有 and / or   --hbf
            if(i!=conditionContexts.size()-1){
                str.append(operatorType);
                str.append(" ");

                conditionFinallyString.append(" "+operatorType.getConditionType()+" ");
                conditionFinallyValueString.append(" "+operatorType.getConditionType()+" ");
            }
		}
		/**
		 * 将or操作的最终数据结果进行判定
		 */
		if("or".equals(operatorType.getConditionType())){
			Map<String,String> aliasResultMap = record.getSourceAliasWhereResultMap();
			boolean isTrue = aliasResultMap.containsValue("true");
			if(isTrue){
				Set<String> aliasSet = aliasResultMap.keySet();
				aliasSet.forEach(key->{
					aliasResultMap.put(key,"true");
				});
			}
		}
	}
	
	/**
	 * 将condition转换为EL表达式
	 * @param condition
	 * @param 
	 */
	public void dealConditionToELNotExistCustId(Condition condition,StringBuffer str,PhysicalRecord record)
	{
		if(condition==null){
			return;
		}
		OperatorSymbolEnum operatorType=condition.getOperatorSymbol();
		
		List<ConditionContext> conditionContexts=condition.getConditionList();
		if(conditionContexts==null||conditionContexts.size()<=0){
			return;
		}
		for(int i=0;i<conditionContexts.size();i++)
		{
			ConditionContext conditionContext=conditionContexts.get(i);
			SimpleConditionContext simpleCondition=conditionContext.getSimpleConditionContext();
			
			if(simpleCondition!=null){
				
				if(simpleCondition.getLeftCondition().equalsIgnoreCase(DwdConstants.CUST_ID_FOR_PEIZHI)||
						simpleCondition.getRightCondition().equalsIgnoreCase(DwdConstants.CUST_ID_FOR_PEIZHI)){
					if(i==conditionContexts.size()-1){
						str.replace(str.length()-4, str.length(), Constants.EMPTY_STR);
					}
					
					continue;
				}
				/**
				 * 计算每个getSimpleConditionContextValue的结果
				 */
				boolean result=getSimpleConditionContextValue(simpleCondition,record);
				str.append(result);
				str.append(" ");
			}
			if(i!=conditionContexts.size()-1){
				str.append(operatorType);
				str.append(" ");
				
				conditionFinallyString.append(" "+operatorType.getConditionType()+" ");
				conditionFinallyValueString.append(" "+operatorType.getConditionType()+" ");
			}
			if(conditionContext.getConditionType().toString().equals("GROUP")){
				str.append("(");
				str.append(" ");
				conditionFinallyString.append(" ( ");
				conditionFinallyValueString.append(" ( ");
			}
			
			Condition childCondition=conditionContext.getChildCondition();
			if(childCondition!=null){
				dealConditionToEL(childCondition,str,record);
			}
			if(conditionContext.getConditionType().toString().equals("GROUP")){
				str.append(")");
				str.append(" ");
				conditionFinallyString.append(" ) ");
				conditionFinallyValueString.append(" ) ");
			}
		}
	}
	
	/**
	 * 计算 SimpleConditionContextValue 结果是true还是false
	 * @param simpleCondition
	 * @return
	 */
	protected boolean getSimpleConditionContextValue(SimpleConditionContext simpleCondition,PhysicalRecord record){
		Expression expression=simpleCondition.getExpressionObj();
		String leftCondition=simpleCondition.getLeftCondition();
		String rightCondition=simpleCondition.getRightCondition();
		conditionFinallyString.append(leftCondition+expression.getExpressionType().getExpression()+"'"+rightCondition+"'");
		//FIXME 条件左右都有可能出现空值,用于做非空判断
//		if(leftCondition==null||leftCondition.trim().equals("")){
//			throw new Exception(record.getSourceSystem()+"_"+record.getPhysicTableName()+"_leftCondition is null");
//		}
//		if(rightCondition==null||rightCondition.trim().equals("")){
//			throw new Exception(record.getSourceSystem()+"_"+record.getPhysicTableName()+"_rightCondition is null");
//		}

	
		String [] leftValues=parameterService.getParaValue(record, leftCondition);
		String [] rightValues=parameterService.getParaValue(record, rightCondition);

		/**
		 * 计算a.name=b.name的结果是true还是false
		 */
		boolean result=calculateExpressionValue(expression,leftValues,rightValues);
		conditionFinallyValueString.append(this.getPrintValueStr(expression, leftValues, rightValues));
		return result;
	}
	/**
	 * 条件归属表在JSON配置中的别名 
	 * 优先使用leftParameter中的别名，如果为空再使用rightParameter的别名
	 * @return
	 */
	protected String getConditionAttributionTableAlias(SimpleConditionContext simpleCondition){
		Expression expression=simpleCondition.getExpressionObj();
		String leftCondition=simpleCondition.getLeftCondition();
		String rightCondition=simpleCondition.getRightCondition();
		
		String tableAlias="";
		Parameter leftParameter = ParamAnalysis.paramAnalysis(leftCondition);
		Parameter rightParameter = ParamAnalysis.paramAnalysis(rightCondition);
		
		if(ParamTypeEnum.VARIABLE.equals(leftParameter.getType())){
			String [] paramValue = ((String)leftParameter.getValue()).split(Constants.SPLIT_PERIOD);
			tableAlias=paramValue[0];
		}
		if(StringUtil.isEmpty(tableAlias)){
			String [] paramValue = ((String)rightParameter.getValue()).split(Constants.SPLIT_PERIOD);
			tableAlias=paramValue[0];
		}
		return tableAlias;
	}
	private  boolean calculateExpressionValue(Expression expression,String [] leftValues,String [] rightValues){
		ExpressionHandler handler= ExpressionHandlerFactory.getExpressionHandler(expression);
		ExpressionTypeEnum expressionType=expression.getExpressionType();
		DataTypeEnum dataType=expression.getDataType();
		this.expressionTypeEnumHandlerName=expressionType.toString()+"_"+dataType.getDataType();
		this.expressionTypeEnumHandlerName=this.expressionTypeEnumHandlerName.toLowerCase();
		boolean b= handler.execute(expression, leftValues, rightValues);
		return b;
	}
	 
	 
	
	/**
	 * 计算逻辑表达式的结果是 true还是false
	 * 逻辑表达式实例:false && ( true || ( false && true ) )
	 * @param elString 逻辑表达式
	 * @return true:表示表达式成立，false表示表达式不成立
	 */
	public boolean dealLogicalOperation(String elString){
		String el = elString;//.substring(elString.indexOf("{")+1, elString.indexOf("}"));
        ScriptEngine engine = DefaultPhysicalConditionFilter.engine;
        //engine.put("money",elValue);
 //       return true;
        boolean eval = false;
		try {
			eval = (boolean) engine.eval(el);
		} catch (ScriptException e) {
			// TODO Auto-generated catch block
			logger.error(e.getMessage(), e);
		}     
		return eval;
	}
	
	public static void test(){
		try
		{
			TargetTableInfo targetInfo= ConfigCache.getTargetTableInfo("SYS0022.CON_L_POLICY.1");
			List<Relation> relations=targetInfo.getRelations();
			StringBuffer str=new StringBuffer("");
			if(relations==null||relations.size()<=0){
				return;
			}
			for(Relation relation:relations)
			{
				Condition condition=relation.getFilter();
				DefaultPhysicalConditionFilter entity=new DefaultPhysicalConditionFilter(condition);
				boolean result=entity.executeFilter(null);
			}
		}
		catch(Exception ex){
			logger.error(ex.getMessage(), ex);
		}
		
	}
	/**
	 * 此方法用来拼接where条件的值
	 * @return
	 */
	private String getPrintValueStr(Expression expression,String [] leftValues,String [] rightValues){
		try{
			StringBuffer leftSB=new StringBuffer("");
			StringBuffer rightSB=new StringBuffer("");
			String leftValue="";
			if(leftValues!=null&&leftValues.length>0){
				int i=0;
				for(String value:leftValues){
					if(i>0){
						leftSB.append(",");
					}
					leftSB.append(value);
					i=i+1;
				}
			}
			String rigthValue="";
			if(rightValues!=null&&rightValues.length>0){
				rigthValue=rightValues[0];
				int i=0;
				for(String value:rightValues){
					if(i>0){
						rightSB.append(",");
					}
					rightSB.append(value);
					i=i+1;
				}
			}
			String result="'"+leftSB.toString()+"'"+expression.getExpressionType().getExpression()+"'"+rightSB.toString()+"'";
			return result;
		}
		catch(Exception ex){
			logger.error(ex.getMessage(), ex);
			return "error";
		}
	}
	public static void main(String[] args){
		test();
	}
	public StringBuffer getConditionFinallyString() {
		return conditionFinallyString;
	}
	
	public StringBuffer getConditionFinallyValueString() {
		return conditionFinallyValueString;
	}
	public String getExpressionTypeEnumHandlerName() {
		return expressionTypeEnumHandlerName;
	}
	public void setExpressionTypeEnumHandlerName(
			String expressionTypeEnumHandlerName) {
		this.expressionTypeEnumHandlerName = expressionTypeEnumHandlerName;
	}
	
	
}
