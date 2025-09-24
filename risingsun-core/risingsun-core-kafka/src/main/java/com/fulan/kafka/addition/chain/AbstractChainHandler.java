package com.fulan.kafka.addition.chain;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import java.io.Serializable;
import java.util.Map;

/**
 * 抽象的链路
 * @author Administrator
 *
 */
public abstract class AbstractChainHandler implements Serializable{
	public AbstractChainHandler next;
	/**
     * 指定下一个执行什么handler
     * 构建一个handler的链
     */
	public AbstractChainHandler linkWith(AbstractChainHandler next){
		this.next = next;
		return next;
	}
	
	/**
	 * 执行下一个handler
	 * @param context
	 * @param result
	 */
	public void executeNextHandler(String topic,String tableName,String rowKey,Map<String,String> context,Map<String,Object> result){
		if(next==null){
			return;
		}
		next.execute(topic,tableName,rowKey,context, result);
	}
	/**
	 * 执行当前handler的处理逻辑,在此方法中判断当前的数据是否执行该方法，如果不执行调用executeNextHandler
	 * 执行链的下一个handler
	 * 
	 * @param context 待处理的上下文内容
	 * @param result 这里存放当前handler执行并且需要流转到下一个handler的结果
	 */
	public  void execute(String topic,String tableName,String rowKey,Map<String,String> context,Map<String,Object> result){
		try
		{
			this.handler(topic,tableName,rowKey,context, result);
		}
		catch(Exception ex){
			PrintLogUtil.println(BusinessException.getErrorMessage(ex));
		}
		executeNextHandler(topic,tableName,rowKey,context,result);
	}
	protected abstract void handler(String topic,String tableName,String rowKey,Map<String,String> context,Map<String,Object> result);


}
