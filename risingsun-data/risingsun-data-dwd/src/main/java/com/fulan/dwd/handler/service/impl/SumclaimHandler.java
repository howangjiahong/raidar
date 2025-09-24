package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

public class SumclaimHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String lossfeetype = params[0][0];
		String personSumclaim = params[1][0];
		String propertySumclaim = params[2][0];
		String carSumclaim = params[3][0];
		switch (lossfeetype){
			case "1":
				return personSumclaim;
			case "3":
				return carSumclaim;
			case "2":
				return propertySumclaim;
			case "0":
				return "0";
			default:
				return "0";
		}
	}
}
