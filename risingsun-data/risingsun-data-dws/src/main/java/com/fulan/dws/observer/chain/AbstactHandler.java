package com.fulan.dws.observer.chain;

import java.io.Serializable;
import java.util.Map;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;

public abstract class AbstactHandler implements Serializable{
	public AbstactHandler next;
	public AbstactHandler linkWith(AbstactHandler next){
		this.next = next;
	    return next;
	}
	
	public  void execute(Map<String,Object> requestMap,Map<String,Object> returnMap){
		try
		{
			this.handler(requestMap,returnMap);
		}
		catch(Exception ex){
			 PrintLogUtil.println(BusinessException.getErrorMessage(ex));
		}
		executeNextHandler(requestMap,returnMap);
	}
	
	protected abstract void handler(Map<String,Object> requestMap,Map<String,Object> returnMap);
	
	public void executeNextHandler(Map<String,Object> requestMap,Map<String,Object> returnMap){
		if(next==null){
            return;
        }
        next.execute(requestMap,returnMap);
	}
	
	
}
