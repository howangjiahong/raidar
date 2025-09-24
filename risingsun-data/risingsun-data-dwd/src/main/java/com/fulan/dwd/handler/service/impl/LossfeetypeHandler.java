package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

/**
 *根据人,财,车的标识类型,确认最终的标识类型
 * 人财车处理逻辑：
 * 人        ==》人
 * 人+财    ==》人
 * 人+车     ==》人
 * 人+财+车  ==》人
 *
 * 车        ==》车
 * 车+财     ==》车
 *
 * 财        ==》财
 * wz
 */
public class LossfeetypeHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

		String personLossfeetype = params[0][0];
		String propertyLossfeetype = params[1][0];
		String carLossfeetype = params[2][0];

		if (StringUtils.isNotBlank(personLossfeetype)&&personLossfeetype.equals("1")) {
			return personLossfeetype;
		}
		if (StringUtils.isNotBlank(carLossfeetype)&&carLossfeetype.equals("3")) {
			return carLossfeetype;
		}
		if (StringUtils.isNotBlank(propertyLossfeetype)&&propertyLossfeetype.equals("2")) {
			return propertyLossfeetype;
		}
		return "0";
	}
}
