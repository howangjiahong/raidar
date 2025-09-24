package com.fulan.ads.addition.chain;

import java.util.Map;

import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.addition.chain.MainAfterOffsetDetailHandler;

/**
 * 主流程执行完毕后执行相关附属操作
 * @author Administrator
 *
 */
public class InitMainAfterHandler extends AbstractChainHandler{

	protected MainAfterOffsetDetailHandler mainAfterOffsetDetailHandler;
	public InitMainAfterHandler(){
		mainAfterOffsetDetailHandler=new MainAfterOffsetDetailHandler();
		initHandlerChain();
	}
	private void initHandlerChain(){
		this.linkWith(mainAfterOffsetDetailHandler);
	}
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		return;
	}

}
