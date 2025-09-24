package com.fulan.dwd.handler.service;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.parameter.service.ParameterService;

import java.util.List;

/**
 * 物理表JSON配置中的specialHandler对应的接口
 * wz
 */
public interface SpecialHandler {
	/**
	 * specialHandler的处理细节
	 * @param physicalRecord 物理表数据
	 * @param param handler的参数
	 * @return handler处理结果
	 * wz
	 */
	public String execute(PhysicalRecord physicalRecord, List<Object> param);
	/**
	 * 获取handler名字
	 * @return handler名字
	 */
	public String getHandlerName();
	 
	public void setParameterService(ParameterService parameterService);
}
