package com.fulan.dwd.json.filter.service.impl;


import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;
import com.fulan.dwd.json.filter.service.ExpressionHandler;
import com.fulan.dwd.json.filter.service.ExpressionHandlerFactory;
import com.fulan.dwd.json.filter.service.PersistSourceRecordFilter;
import com.fulan.dwd.json.filter.service.SimpleParameterService;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.SimpleConditionContext;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.source.config.model.Expression;
import org.apache.log4j.Logger;

import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import java.util.List;

public class DefaultPersistSourceRecordFilter implements PersistSourceRecordFilter {
	private static Logger logger = Logger.getLogger(DefaultPersistSourceRecordFilter.class);
	Condition condition;
	SimpleParameterService simpleParameterService;
	public static ScriptEngineManager manager;
	public static ScriptEngine engine;
	/**
	 * 生成原始的where条件字符串 用于异常定位
	 * YHP-20191128
	 */
	protected StringBuffer conditionFinallyString=new StringBuffer("");
	/**
	 * 生成原始的where条件的值的字符串，用于异常定位
	 * 20191128
	 */
	protected StringBuffer conditionFinallyValueString=new StringBuffer("");
	
	static{
		manager = new ScriptEngineManager();
        engine = manager.getEngineByName("js");
	}
	public DefaultPersistSourceRecordFilter(Condition condition){
		this.condition = condition;
		simpleParameterService=new SimpleParameterServiceImpl();
	}
	/**
	 * 判断数据是否满足filter中的过滤条件，如果满足条件返回true,不满足条件返回false
	 * condition：为filter
	 */
	public boolean executeFilter(PersistSourceRecord record)
	{
		/**
		 * 1.将condition解析为el表达
		 *   1)处理每个SimpleConditionContext的计算结果
		 *   2)跟进json配置将SimpleConditionContext的计算结果拼接成el表达式 false && ( true || ( false && true ) )
		 * 2.计算el表达的最终结果为true还是false
		 */
		StringBuffer str=new StringBuffer("");
		dealConditionToEL(condition,str,record);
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
	public void dealConditionToEL(Condition condition,StringBuffer str,PersistSourceRecord record) 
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
	}
	
	/**
	 * 计算 SimpleConditionContextValue 结果是true还是false
	 * @param simpleCondition
	 * @return
	 */
	private boolean getSimpleConditionContextValue(SimpleConditionContext simpleCondition,PersistSourceRecord record){
		boolean result=false;
		try
		{
			Expression expression=simpleCondition.getExpressionObj();
			String leftCondition=simpleCondition.getLeftCondition();
			String rightCondition=simpleCondition.getRightCondition();
			if(leftCondition==null){
				throw new Exception("getSimpleConditionContextValue__"+record.getSourceSystem()+"_"+record.getTableName()+"_leftCondition is null");
			}
			if(rightCondition==null){
				throw new Exception("getSimpleConditionContextValue__"+record.getSourceSystem()+"_"+record.getTableName()+"_rightCondition is null");
			}
			/**
			 * a.name=b.name
			 * 获取a.name具体的值
			 * 获取b.name具体的值
			 */
			String [] leftValues=simpleParameterService.getParamValue(record, leftCondition);
			String [] rightValues=simpleParameterService.getParamValue(record, rightCondition);
			/**
			 * 计算a.name=b.name的结果是true还是false
			 */
			result=calculateExpressionValue(expression,leftValues,rightValues);
			conditionFinallyString.append(this.getPrintFilterStr(expression, leftCondition, rightCondition));
			conditionFinallyValueString.append(this.getPrintValueStr(expression, leftValues, rightValues));
			if(result==false){
				String leftValue="";
				if(leftValues!=null&&leftValues.length>0){
					leftValue=leftValues[0];
				}
				String rigthValue="";
				if(rightValues!=null&&rightValues.length>0){
					rigthValue=rightValues[0];
				}
//				PrintTestExceptionUtil.filterError(leftCondition,rightCondition,expression.getExpressionType().getExpression(),leftValue,rigthValue);
			}
		}
		catch(Exception ex){
			logger.error(ex.getMessage(), ex);
		}
		return result;
	}
	/**
	 * 计算Expression表达的值
	 * @param expression
	 * @param leftValues
	 * @param rigthValues
	 * @return
	 */
	private   boolean calculateExpressionValue(Expression expression,String[] leftValues,String[] rigthValues){
		//如果异常就返回true yuhaipeng
		try
		{
			ExpressionHandler handler= ExpressionHandlerFactory.getExpressionHandler(expression);
			boolean b= handler.execute(expression, leftValues, rigthValues);
			return b;
		}
		catch(Exception ex){
			return true;
		}
	}
	 
	/**
	 * 计算逻辑表达式的结果是 true还是false
	 * 逻辑表达式实例:false && ( true || ( false && true ) )
	 * @param elString 逻辑表达式
	 * @return true:表示表达式成立，false表示表达式不成立
	 */
	public boolean dealLogicalOperation(String elString){
		String el = elString;
        boolean eval = false;
		try {
			eval = (boolean) engine.eval(el);
		} catch (ScriptException e) {
			// TODO Auto-generated catch block
			logger.error(e.getMessage(), e);
		}     
		return eval;
	}
	
	
	private String getPrintFilterStr(Expression expression,String leftCondition,String rightCondition){
		StringBuffer sb= new StringBuffer("");
		if(leftCondition!=null){
			sb.append(leftCondition);
			sb.append(" ");
		}
		if(expression!=null){
			sb.append(expression.getExpressionType().getExpression());
			sb.append(" ");
		}
		if(rightCondition!=null){
			sb.append(rightCondition);
			sb.append(" ");
		}
		return sb.toString();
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
	public StringBuffer getConditionFinallyString() {
		return conditionFinallyString;
	}
	public void setConditionFinallyString(StringBuffer conditionFinallyString) {
		this.conditionFinallyString = conditionFinallyString;
	}
	public StringBuffer getConditionFinallyValueString() {
		return conditionFinallyValueString;
	}
	public void setConditionFinallyValueString(
			StringBuffer conditionFinallyValueString) {
		this.conditionFinallyValueString = conditionFinallyValueString;
	}
	
}
