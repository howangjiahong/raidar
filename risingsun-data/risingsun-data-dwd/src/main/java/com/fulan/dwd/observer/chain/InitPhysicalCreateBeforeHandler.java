package com.fulan.dwd.observer.chain;

import java.util.Map;

import com.fulan.dwd.observer.service.*;
import com.fulan.ods.addition.chain.AbstractChainHandler;

/**
 * 物理对象创建前的特殊处理
 * @author Administrator
 *
 */
public class InitPhysicalCreateBeforeHandler extends AbstractChainHandler{

	private static final long serialVersionUID = 4366636264453293818L;
	protected AbstractChainHandler prplpersonNumHandler;
	protected AbstractChainHandler sumClaimHandler;
	protected AbstractChainHandler majorCasesSignHandler;
	protected AbstractChainHandler makeSignOfLess1wHandler;
	protected AbstractChainHandler ccMiddleGdPolicyNoHandler;
	protected AbstractChainHandler ccMiddleGdRegistNoHandler;
	protected AbstractChainHandler ccMiddlePolicyDayHandler;


	public InitPhysicalCreateBeforeHandler(){
		prplpersonNumHandler=new PrplpersonNumHandler();
		sumClaimHandler=new SumClaimHandler();
		majorCasesSignHandler=new MajorCasesSignHandler();
		makeSignOfLess1wHandler = new MakeSignOfLess1wHandler();
		ccMiddleGdPolicyNoHandler = new CcMiddleGdPolicyNoHandler();
		ccMiddleGdRegistNoHandler = new CcMiddleGdRegistNoHandler();
		ccMiddlePolicyDayHandler = new MiddleCcGdPolicyNoDayHandler();

		initHandlerChain();
	}
	private void initHandlerChain(){
		this.linkWith(prplpersonNumHandler)
				.linkWith(sumClaimHandler)
				.linkWith(majorCasesSignHandler)
				.linkWith(makeSignOfLess1wHandler)
				.linkWith(ccMiddleGdPolicyNoHandler)
				.linkWith(ccMiddleGdRegistNoHandler)
				.linkWith(ccMiddlePolicyDayHandler);
	}
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		return;
		
	}
	 
}
