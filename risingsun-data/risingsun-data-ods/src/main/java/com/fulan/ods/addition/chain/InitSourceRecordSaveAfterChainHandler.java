package com.fulan.ods.addition.chain;

import java.util.Map;

/**
 * 执行SourceRecord保存后执行相关操作
 * @author Administrator
 *
 */
public class InitSourceRecordSaveAfterChainHandler extends AbstractChainHandler{
	/**
	 * 创建链路
	 */
	public InitSourceRecordSaveAfterChainHandler(){
		initHandlerChain();
	}
	private void initHandlerChain(){
	}
	/**
	 * 此类主要为了创建链路，handler不执行具体的方法s
	 */
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		return;
	}

}
