package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.CustDataRules;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * PTY_ADDR 地址有效标识处理器
 * @author hubo
 * @version 1.0.0
 * @date 2018年1月16日 下午2:02:06
 *
 */
public class AddrFlgHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		// 地址
		String addr = params[0][0];
		return CustDataRules.validAddr(addr) ? "1" : "0";
	}

}
