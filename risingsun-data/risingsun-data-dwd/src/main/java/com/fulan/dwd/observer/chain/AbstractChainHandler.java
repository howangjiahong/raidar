package com.fulan.dwd.observer.chain;

import java.io.Serializable;
import java.util.Map;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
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
	 * @param next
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
	public void executeNextHandler(Map<String,Object> context,Map<String,Object> result){
		if(next==null){
			return;
		}
		next.execute(context, result);
	}
	/**
	 * 执行当前handler的处理逻辑,在此方法中判断当前的数据是否执行该方法，如果不执行调用executeNextHandler
	 * 执行链的下一个handler
	 * 
	 * @param context 待处理的上下文内容
	 * @param result 这里存放当前handler执行并且需要流转到下一个handler的结果
	 */
	public  void execute(Map<String,Object> context,Map<String,Object> result){
		try
		{
			this.handler(context, result);
		}
		catch(Exception ex){
			PrintLogUtil.println(BusinessException.getErrorMessage(ex));
		}
		executeNextHandler(context,result);
	}
	protected abstract void handler(Map<String,Object> context,Map<String,Object> result);
	
}
