package com.fulan.dwd.observer.chain;

import java.util.Map;

import com.fulan.dwd.observer.service.Less1WClaimdateHandler;
import com.fulan.dwd.observer.service.SendPersonOfBigCaseHandler;
import com.fulan.dwd.observer.service.UserRegistCheckHandler;
import com.fulan.ods.addition.chain.AbstractChainHandler;
/**
 * 物理表保存后执行相关特殊处理
 * @author Administrator
 *
 */
public class InitPhysicalSaveAfterHandler extends AbstractChainHandler{

	private static final long serialVersionUID = 6970739320815026342L;
//	protected AbstractChainHandler userRegistCheckHandler;
	protected AbstractChainHandler sendPersonOfBigCaseHandler;
	protected Less1WClaimdateHandler less1WClaimdateHandler;

	public InitPhysicalSaveAfterHandler(){
//		userRegistCheckHandler=new UserRegistCheckHandler();
		sendPersonOfBigCaseHandler = new SendPersonOfBigCaseHandler();
		less1WClaimdateHandler = new Less1WClaimdateHandler();
		this.initHandlerChain();
	}
	private void initHandlerChain(){
//		this.linkWith(userRegistCheckHandler)
		this.linkWith(sendPersonOfBigCaseHandler)
				.linkWith(less1WClaimdateHandler);
	}
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		return;
	}

}
