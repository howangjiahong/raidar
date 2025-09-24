package com.fulan.dwd.json.where;


import com.fulan.dwd.json.enumeration.ConditionTypeEnum;
import com.fulan.dwd.json.enumeration.OperatorSymbolEnum;
import com.fulan.dwd.json.filter.service.ExpressionHandler;
import com.fulan.dwd.json.filter.service.ExpressionHandlerFactory;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.SimpleConditionContext;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.dwd.parameter.service.impl.ParameterServiceImpl;
import com.fulan.ods.source.config.model.Expression;


public class WhereConditionFilter {
	private ParameterService parameterService=new ParameterServiceImpl();
	public boolean execute(PhysicalRecord record, Condition condition){
		if(condition == null || condition.getConditionList() == null
				|| condition.getConditionList().isEmpty()){
			return true;
		}
		boolean result = false;
		if(condition.getOperatorSymbol().equals(OperatorSymbolEnum.AND)){
			result=true;
			for(ConditionContext context :condition.getConditionList()){
				result = result && this.executeContext(context, record);
				if(!result){//或的情况，只要有一个true立马返回
					break;
				}
			}
		}else{
			result = false;
			for(ConditionContext context :condition.getConditionList()){
				result = result || this.executeContext(context, record);
				if(result){//或的情况，只要有一个true立马返回
					break;
				}
			}
		}
		
		return result;
	}
	
	public boolean executeContext(ConditionContext context,PhysicalRecord record){
		if(context.getConditionType().equals(ConditionTypeEnum.SIMPLE)){
			return this.getSimpleConditionContextValue(context.getSimpleConditionContext(), record);//TODO 不同expression比较即可
		}else{
			return this.execute(record, context.getChildCondition());
		}
	}
	
	private boolean getSimpleConditionContextValue(SimpleConditionContext simpleCondition, PhysicalRecord record) {
		Expression expression=simpleCondition.getExpressionObj();
		String leftCondition=simpleCondition.getLeftCondition();
		String rightCondition=simpleCondition.getRightCondition();
	
		String [] leftValues=parameterService.getParaValue(record, leftCondition);
		String [] rightValues=parameterService.getParaValue(record, rightCondition);

		/**
		 * 计算a.name=b.name的结果是true还是false
		 */
		boolean result=calculateExpressionValue(expression,leftValues,rightValues);
		return result;
	}
	private  boolean calculateExpressionValue(Expression expression,String [] leftValues,String [] rightValues){
		ExpressionHandler handler= ExpressionHandlerFactory.getExpressionHandler(expression);
		boolean b= handler.execute(expression, leftValues, rightValues);
		return b;
	}
}
