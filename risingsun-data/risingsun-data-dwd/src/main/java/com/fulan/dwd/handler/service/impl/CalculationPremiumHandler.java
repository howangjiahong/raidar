package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * 计算保费
 * @author Administrator
 *
 */
public class CalculationPremiumHandler extends AbstractSpecialHandler {
	@Override
	public String getHandlerName() {
		return "calculationPremium";
	}
	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord,
									   String[]... params) {
		String preminum=params[0][0];
		String vat=params[1][0];
		String exchrate=params[2][0];
		if(StringUtil.isEmpty(preminum)){
			preminum="0";
		}
		if(StringUtil.isEmpty(vat)){
			vat="0";
		}
		if(StringUtil.isEmpty(exchrate)){
			exchrate="1";
		}
		Double preminum_value=Double.valueOf(preminum);
		Double vat_value=Double.valueOf(vat);
		Double exchrate_value=Double.valueOf(exchrate);
		Double value=(preminum_value-vat_value)*exchrate_value;
		return value.toString();
	}

}
