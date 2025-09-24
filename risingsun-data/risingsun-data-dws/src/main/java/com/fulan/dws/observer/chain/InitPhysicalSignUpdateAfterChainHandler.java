package com.fulan.dws.observer.chain;

import java.util.Map;

import com.fulan.dws.observer.service.PhysicalSignUpdateMonitorHandler;



/**
 * 汇总表监控，当物理表的标记位更新成功后监控
 * 此监控后续下线处理,
 * 只是用于生产环境的数据验证，排查数据是否正常累加和回退
 * @author Administrator
 *
 */
public class InitPhysicalSignUpdateAfterChainHandler extends AbstactHandler{

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	private AbstactHandler physicalSignUpdateMonitorHandler;
	public InitPhysicalSignUpdateAfterChainHandler(){
		physicalSignUpdateMonitorHandler=new PhysicalSignUpdateMonitorHandler();
		this.initChain();
	}
	public void initChain(){
		this.linkWith(physicalSignUpdateMonitorHandler);
	}
	@Override
	protected void handler(Map<String,Object> requestMap,Map<String,Object> returnMap) {
		return;
	}

}
