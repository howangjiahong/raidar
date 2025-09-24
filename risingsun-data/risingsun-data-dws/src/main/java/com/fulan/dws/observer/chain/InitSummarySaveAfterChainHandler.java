package com.fulan.dws.observer.chain;

import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.service.UserRpHisWaitingNumHandler;

public class InitSummarySaveAfterChainHandler extends AbstractChainHandler{

	private static final long serialVersionUID = 6869448364052882949L;
    private UserRpHisWaitingNumHandler userRpHisWaitingNumHandler;
	public InitSummarySaveAfterChainHandler(){
		userRpHisWaitingNumHandler = new UserRpHisWaitingNumHandler();
		this.initChain();
	}
	public void initChain(){
        this.linkWith(userRpHisWaitingNumHandler);
    }
	@Override
	protected void handler(SummaryRecord summaryRecord) {
		return;
	}

}
