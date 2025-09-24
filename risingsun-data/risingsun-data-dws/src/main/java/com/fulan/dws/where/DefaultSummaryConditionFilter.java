package com.fulan.dws.where;

import java.util.List;

import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;

import org.apache.log4j.Logger;

import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;
import com.fulan.dwd.json.filter.service.ExpressionHandler;
import com.fulan.dwd.json.filter.service.ExpressionHandlerFactory;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.SimpleConditionContext;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.parameter.service.DwsParameterService;
import com.fulan.dws.parameter.service.impl.DwsParameterServiceImpl;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.ExpressionTypeEnum;
import com.fulan.ods.source.config.model.Expression;

public class DefaultSummaryConditionFilter {
	private static Logger logger = Logger.getLogger(DefaultSummaryConditionFilter.class);
	/**
	 * 生成原始的where条件字符串 用于异常定位
	 */
	protected StringBuffer conditionFinallyString=new StringBuffer("");
	/**
	 * 生成原始的where条件的值的字符串，用于异常定位
	 */
	protected StringBuffer conditionFinallyValueString=new StringBuffer("");
	protected DwsParameterService parameterService;
	protected Condition condition;
	private String expressionTypeEnumHandlerName="";
	
	public static ScriptEngineManager manager;
	public static ScriptEngine engine;
	
	static{
		manager = new ScriptEngineManager();
        engine = manager.getEngineByName("js");
	}
	
	public DefaultSummaryConditionFilter(Condition condition){
		this.condition=condition;
		this.parameterService=new DwsParameterServiceImpl();
	}
	public boolean executeFilter(SummaryRecord record) {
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
	
	public void dealConditionToEL(Condition condition,StringBuffer str,SummaryRecord record){
		if(condition==null){
			return;
		}
		OperatorSymbolEnum operatorType=condition.getOperatorSymbol();
		List<ConditionContext> conditionContexts=condition.getConditionList();
		if(conditionContexts==null||conditionContexts.size()<=0){
			return;
		}
		for(int i=0;i<conditionContexts.size();i++){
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
	protected boolean getSimpleConditionContextValue(SimpleConditionContext simpleCondition,SummaryRecord record){
		Expression expression=simpleCondition.getExpressionObj();
		String leftCondition=simpleCondition.getLeftCondition();
		String rightCondition=simpleCondition.getRightCondition();
		conditionFinallyString.append(leftCondition+expression.getExpressionType().getExpression()+"'"+rightCondition+"'");

		String [] leftValues=parameterService.getParaValue(record, leftCondition);
		String [] rightValues=parameterService.getParaValue(record, rightCondition);
		
		/**
		 * 计算a.name=b.name的结果是true还是false
		 */
		boolean result=calculateExpressionValue(expression,leftValues,rightValues);
		conditionFinallyValueString.append(this.getPrintValueStr(expression, leftValues, rightValues));
		return result;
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
	
	/**
	 * 计算逻辑表达式的结果是 true还是false
	 * 逻辑表达式实例:false && ( true || ( false && true ) )
	 * @param elString 逻辑表达式
	 * @return true:表示表达式成立，false表示表达式不成立
	 */
	public boolean dealLogicalOperation(String elString){
		String el = elString;//.substring(elString.indexOf("{")+1, elString.indexOf("}"));
        ScriptEngine engine = DefaultSummaryConditionFilter.engine;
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
}
