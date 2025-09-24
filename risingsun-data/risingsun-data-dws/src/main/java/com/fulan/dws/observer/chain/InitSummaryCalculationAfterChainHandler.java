package com.fulan.dws.observer.chain;

import java.util.Map;

import com.fulan.dws.observer.service.SummaryCalculationMonitorHandler;

/**
 * 汇总字段计算完毕后执行相关特殊处理
 * 本类主要用来进行相关埋点监控操作
 * @author Administrator
 *
 */
public class InitSummaryCalculationAfterChainHandler extends AbstactHandler{

	private static final long serialVersionUID = -6225017639588841779L;
	private AbstactHandler summaryCalculationMonitorHandler;
	public InitSummaryCalculationAfterChainHandler(){
		summaryCalculationMonitorHandler=new SummaryCalculationMonitorHandler();
		this.initChain();
	}
	public void initChain(){
		this.linkWith(summaryCalculationMonitorHandler);
	}
	@Override
	protected void handler(Map<String, Object> requestMap,
			Map<String, Object> returnMap) {
		return;
		
	}

}
