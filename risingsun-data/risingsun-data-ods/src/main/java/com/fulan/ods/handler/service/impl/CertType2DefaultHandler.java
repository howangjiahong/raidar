package com.fulan.ods.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.enumeration.CertTypeEnum;
import com.fulan.core.base.util.HMTCardUtil;
import com.fulan.core.base.util.IDCardUtil;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang.StringUtils;
import java.util.Arrays;
import java.util.Map;

/**
 * 校验证件号码为证件类型赋值默认值
 *
 * 配置样例:
 *   {
 *     "specialConfigs": [
 *       {
 *         "handlerName": "certtype2default",
 *         "cols": [
 *           "小写证件号码字段名字",
 *           "小写证件类型字段名字"
 *         ]
 *       }
 *     ],
 *     "tableName": "大写不加系统号表名"
 *   }
 * wz
 */
public class CertType2DefaultHandler implements ISourceSpecialHandler {

	//该数组常量用于港澳台特殊处理
	final static String[] SYSTEM_ENUM={"SYS0002","SYS0006","SYS0010","SYS0014","SYS0020","SYS0021","SYS0022","SYS0024",
			"SYS0028","SYS0030","SYS0038","SYS0040","SYS0044","SYS0057","SYS0062","SYS0064"};

	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.HANDLER_CERTTYPE2DEFAULT.getSpecialHandlerNameStr();
	}

	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String, String> oriMap) {
		/*
		 * 1.过滤 handler字段为空的垃圾数据
		 */
		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return ;
		}

		/*
		 * 2.校验证件号码为证件类型赋值默认值,遍历处理所有已配置的字段
		 */
		String systemCode = oriMap.get(JsonParsingConstants.SOURCESYSTEM);
		for (int i = 0; i < configCols.length; i=i+2) {
			String certNoName = configCols[i];
			String certTypeName = configCols[i + 1];
			String certNoValue= oriMap.get(certNoName);
			String certTypeValue= oriMap.get(certTypeName);
			if (StringUtils.isNotBlank(certTypeValue)) {
				continue;
			}
			/*
			校验证件号码是否符合港澳台规则,符合赋值证件类型
			 */
			oriMap.put(certNoName,this.dealHMT(systemCode,certNoValue,certTypeValue));
			/*
			校验证件号码是否符合身份证的规则,符合赋值证件类型
			 */
			oriMap.put(certNoName,this.dealIdCard(certNoValue,certTypeValue));
		}
	}

	/**
	 * 校验证件号码是否符合港澳台规则,符合赋值证件类型
	 * @param systemCode 系统号
	 * @param certNo 证件号码
	 * @param certType 处理前的证件类型
	 * @return 处理之后的证件类型
	 * wz
	 */
	private String dealHMT(String systemCode,String certNo,String certType){
		if (!HMTCardUtil.isHMTValid(certNo)) {
			return certType;
		}
		if (!Arrays.asList(SYSTEM_ENUM).contains(systemCode.toUpperCase())) {
			return CertTypeEnum.HMT_IDENTITY_CARD.getCode();
		}
		if (certNo.startsWith(Constants.G_JJZ_START)||certNo.startsWith(Constants.A_JJZ_START)) {
			return Constants.GA_JZZ;
		}
		if (certNo.startsWith(Constants.TW_JJZ_START)) {
			return Constants.TW_JZZ;
		}
		return certType;
	}


	/**
	 * 校验证件号码是否符合身份证的规则,符合赋值证件类型
	 * @param certNo 证件号码
	 * @param certType 证件类型
	 * @return 处理之后的证件类型
	 */
	private String dealIdCard(String certNo,String certType){
		if (IDCardUtil.isValid(certNo)) {
			return CertTypeEnum.RESIDENT_IDENTITY_CARD.getCode();
		}
		return certType;
	}
}
