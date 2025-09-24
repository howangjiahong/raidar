package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.CustDataRules;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * PTY_INDV 性别处理器
 * @author hubo
 * @version 1.0.0
 * @date 2018年1月16日 下午2:03:45
 *
 */
public class SexHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		// 性别
		String gender = params[0][0];
		// 证件类型
		String certtype = params[1][0];
		// 证件号码
		String certno = params[2][0];
		return CustDataRules.validSex(gender,certtype,certno);
	}

}
