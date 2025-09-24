package com.fulan.core.base.util;

import com.fulan.core.base.constants.Constants;
import org.apache.commons.lang3.StringUtils;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.regex.Pattern;


/**
 * 客户相关表 部分字段数据处理 PTY_INDV,PTY_ADDR,PTY_TEL
 * 
 * @author hubo
 * @version 1.0
 * @date 2018年1月2日 上午10:05:33
 * @github https://github.com/yinifeng
 *
 */
public class CustDataRules {
	/** 手机号码正则表达式 */
//	private static final Pattern PHONE_PATTERN = Pattern
//			.compile("^((13[0-9])|(14([0-5]|[7]))|(15([0-4]|[5-9]))|(17([0-3]|[5-9]))|(18[0-4,5-9]))[0-9]{8}$");
	private static final Pattern PHONE_PATTERN = Pattern.compile("^(1[0-9]{10})$");
	/** 带区号电话正则表达式 */
	private static final Pattern TEL_PATTERN_1 = Pattern
			.compile("^([0][1-9]{2}-[0-9]{7,8})|([0][1-9]{3}-[0-9]{7,8})$");
	/** 不带区号电话正则表达式 */ //110规则修改不能以0和1开头
	private static final Pattern TEL_PATTERN_2 = Pattern.compile("^[2-9]{1}[0-9]{6,7}$");
	/** 数字正则 */
	private static final Pattern NUM_PATTERN = Pattern.compile("\\d+");
	/** 中文正则 */
	private static final Pattern CHINESE_PATTERN = Pattern.compile("[\u4e00-\u9fa5]");
	/** 女 男 未知 未说明 */
	public static final String[] SEX_ENUM = { "2", "1", "0", "9" };
	/** 居民省份证类型 */
	private static final String ID_TYPE_1 = "111";
	/** 内部证件 */
	private static final String ID_TYPE_2 = "615";
	/** 户口簿 */
	private static final String ID_TYPE_3 = "113";
	/** 虚拟身份证 */
	private static final String ID_TYPE_4 = "605";
	/** 港澳台居住證 */
	private static final String ID_TYPE_5 = "645";
	/** 内部证件789开头 */
	private static final String ERROR_NUM = "0,7,8,9";

	/** 最小日期 */
	private final static String MIN_DAY = "19000101";

	/**
	 * 电话表PTY_TEL校验
	 * 
	 * <pre>
	 * 	1、先校验手机 为手机格式 并且所有字符不相同
	 *  2、再校验电话号码 大于9位 对带有区号正则校验
	 * </pre>
	 * 
	 * @param tel
	 */
	public static boolean validTel(String tel) {
		if (StringUtils.isBlank(tel)) {
			return false;
		}
		if (PHONE_PATTERN.matcher(tel).matches()) {// 是手机号码
			return !checkSimilar(tel);
		} else {
			if (tel.length() > 9) {
				return TEL_PATTERN_1.matcher(tel).matches() && !checkSimilar(tel);
			} else {
				return TEL_PATTERN_2.matcher(tel).matches() && !checkSimilar(tel);
			}
		}
	}
	/**
	 * 电话表PTY_TEL校验
	 *
	 * <pre>
	 * 	1、先校验手机 为手机格式 并且所有字符不相同
	 *
	 * </pre>
	 *
	 * @param tel
	 */
	public static boolean validTelephone(String tel) {
		if (StringUtils.isBlank(tel)) {
			return false;
		}
		if (PHONE_PATTERN.matcher(tel).matches()) {// 是手机号码
			return !checkSimilar(tel);
		}
		return false;
	}

	/**
	 * 地址处理
	 * 
	 * <pre>
	 * 地址包含中文并且中文字符大于等于8个
	 * </pre>
	 * 
	 * @param addr
	 */
	public static boolean validAddr(String addr) {
		if (StringUtils.isBlank(addr)) {
			return false;
		}
		return isContainChinese(addr) && getChineseLength(addr) >= 8;
	}

	/**
	 * 生日处理
	 * 
	 * @param birthDay
	 *            生日
	 * @param idType
	 *            证件类型
	 * @param idCard
	 *            证件号码
	 * @return
	 * 1.如果证件类型 证件号码为空，并且birthDay不为空 而且符合格式 则格式化，否则输出空
	 * 2.如果是港澳台的 执行截取流程
	 * 3.如果是身份证 执行截取流程(111,113,)
	 * 4.已上条件的都不满足 并且birthDay不为空 而且符合格式 则格式化，否则输出空
	 */
	public static String validBirthDay(String birthDay, String idType, String idCard) {
		if (StringUtils.isBlank(idType) || StringUtils.isBlank(idCard)) {
			return (StringUtils.isNotEmpty(birthDay) && validDate(birthDay)) ? formatDate(birthDay) : StringUtils.EMPTY;
		}
		try {
			// 是这几种证件号码
//			if(idType.equals(HMTCardUtil.IDTYPE)||idType.equals(Constants.GA_JZZ)||idType.equals(Constants.TW_JZZ)){
//				return HMTCardUtil.getBirthDate(idCard, birthDay);
//			}
			 if (checkIdCard(idType, idCard)) {
				return formatDate(idCard.substring(6, 14));
			} else {
				return validDate(birthDay) ? formatDate(birthDay) : StringUtils.EMPTY;
			}
		} catch (Exception e) {
			return validDate(birthDay) ? formatDate(birthDay) : StringUtils.EMPTY;
		}
	}

	/**
	 * 性别处理
	 * 
	 * @param sexValue
	 *            性别
	 * @param idType
	 *            证件类型
	 * @param idCard
	 *            证件号码
	 * @return
	 */
	public static String validSex(String sexValue, String idType, String idCard) {
		if (StringUtils.isBlank(idType) || StringUtils.isBlank(idCard)) {
			return sexValue;
		}
		try {
//			if(idType.equals(HMTCardUtil.IDTYPE)||idType.equals(Constants.GA_JZZ)||idType.equals(Constants.TW_JZZ)){
//				return HMTCardUtil.getSex(idCard, sexValue);
//			}
			// 是这几种证件号码 : SEX_ENUM[2]
			 if (checkIdCard(idType, idCard)) {
				return SEX_ENUM[(Integer.valueOf(idCard.substring(16, 17)) % 2)];
			} else {
				return sexValue;
			}
		} catch (Exception e) {
			return sexValue;
		}
	}

	/**
	 * 判断字符串是否有中文
	 * 
	 * @param str
	 * @return
	 */
	private static boolean isContainChinese(String str) {
		return CHINESE_PATTERN.matcher(str).find();
	}

	/**
	 * 获取中文字符的长度
	 * 
	 * @param str
	 * @return
	 */
	private static int getChineseLength(String str) {
		int chineseLength = 0;
		if(str != null && str.length() != 0){
			char[] charArray = str.toCharArray();
			for(char c:charArray){
				if(isContainChinese(String.valueOf(c))){
					chineseLength += 1;
				}
			}
		}
		return chineseLength;
	}

	/**
	 * 判断某个字符串每个字符是否都相等
	 * 
	 * @param str
	 * @return
	 */
	private static boolean checkSimilar(String str) {
		String chr = str.trim().substring(0, 1);
		int length = str.trim().length();
		for (int i = 0; i < length; i++) {
			char charAt = str.trim().charAt(i);
			if (!chr.equals(String.valueOf(charAt))) {
				return false;
			}
		}
		return true;
	}

	/**
	 * 根据证件类型校验证件号码
	 * 
	 * @param idType
	 * @param idCard
	 * @return
	 */
	private static boolean checkIdCard(String idType, String idCard) {
		if (ID_TYPE_1.equals(idType) || ID_TYPE_3.equals(idType)) {
			return IDCardUtil.is18Valid(idCard);
		} else if (ID_TYPE_2.equals(idType) || ID_TYPE_4.equals(idType)) {
			if (idCard.length() != 18) {
				return false;
			}
			if (!(NUM_PATTERN.matcher(idCard).matches())) {
				return false;
			}
			// 789开头
			String firstStr = idCard.substring(0, 1);
			// Pattern numPattern1 = Pattern.compile("[0-6]*");
			if (ERROR_NUM.indexOf(firstStr) == -1) {
				return false;
			}
			if (IDCardUtil.is18Valid(idCard)) {// 如果为身份证
				return false;
			}
			if (!validDate(idCard.substring(6, 14))) {// 日期符合规则
				return false;
			}
			return true;
		}
		return false;
	}

	/**
	 * 校验日期
	 * 
	 * @param birth
	 * @return
	 */
	private static boolean validDate(String birth) {
		try {
			SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
			DateUtil.setTimeZone(sdf);
			String currtDate = sdf.format(new Date());
			if (MIN_DAY.compareTo(birth) > 0 || currtDate.compareTo(birth) < 0) {
				return false;
			}
			Date birthDate = sdf.parse(birth);
			if (!birth.equals(sdf.format(birthDate)))
				return false;
		} catch (ParseException e) {
			return false;
		}
		return true;
	}

	/**
	 * 格式化生日日期格式
	 * 
	 * @return
	 */
	private static String formatDate(String date) {
		if(date == null || !validDate(date)){
			return Constants.EMPTY_STR;
		}
		return date.length() < 8 ? "" : (date.substring(0, 4) + "-" + date.substring(4, 6) + "-" + date.substring(6));
	}
}
