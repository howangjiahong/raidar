package com.fulan.core.base.util;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.regex.Pattern;

/**
 * 港澳台居民居住证检核标准：
*长度为18位，前面17位须是数字，最后一位为大小写的字母X/x
*25、最后一位校验位须符合身份证号编码规则；
*26、第7到14位数字和出生日期保持一致;
*27、第17位代表性别，奇数为男，偶数为女，和性别应保持一致
*28、前六位号码：香港居民公民身份号码地址码使用810000，澳门居民公民身份号码地址码使用820000，台湾居民公民身份号码地址码使用830000
 * @author c_mengkaiqiang
 *
 */
public class HMTCardUtil {
	
	final static String MIN_DAY="19000101";
    final static char[] PARITYBIT = {'1', '0', 'X', '9', '8', '7', '6', '5', '4', '3', '2'};
	private static final Pattern PATTERN_X = Pattern.compile("^(\\d{17}(X|x))$");
	private static final Pattern PATTERN = Pattern.compile("^\\d{18}$");
	public static final String IDTYPE="645";
	public static final String H_START="810000";//香港身份证开头
	public static final String M_START="820000";//澳门身份证开头
	public static final String T_START="830000";//台湾身份证开头
    final static int[] POWER = {7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2};
	/**
     * 港澳台居住證校驗規則
     * @param id
     * @return
     */
    public final static boolean isHMTValid(String id){
    	if(id ==null || id.length() !=18){
    		return false;
    	}
    	
    	if(PATTERN.matcher(id).matches()||PATTERN_X.matcher(id).matches()){
    		if(!(id.startsWith(H_START)||id.startsWith(M_START)||id.startsWith(T_START))){
    			return false;
    		}
    		if(!validDate(id)){
    			return false;
    		}
    		return validParityBit(id);
    	}
    	return false;
    }
	/**
	 * 第17位代表性别，奇数为男，偶数为女，和性别保存一致
	 * @param id
	 * @param defaultSex
	 * @return
	 */
    public final static String getSex(String id,String defaultSex){
    	if(!isHMTValid(id)){
    		return defaultSex;
    	}
    	return CustDataRules.SEX_ENUM[(Integer.valueOf(id.substring(16, 17)) % 2)];
    }
    /**
     * 第7位到14位数字和出生日期保持一致
     * @param id
     * @param defaultBirthDate
     * @return
     */
    public final static String getBirthDate(String id,String defaultBirthDate){
    	if(!isHMTValid(id)){
    		return formatDate(defaultBirthDate);
    	}
    	String date=id.substring(6, 14);
    	return formatDate(date);
    }
    
    private static String formatDate(String date) {
		return date.length() < 8 ? "" : (date.substring(0, 4) + "-" + date.substring(4, 6) + "-" + date.substring(6));
	}
    
	private static boolean validDate(String id)
    {
        try
        {
            String birth = id.substring(6, 14);
            SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
            DateUtil.setTimeZone(sdf);
            String currtDate = sdf.format(new Date());
            if(MIN_DAY.compareTo(birth) > 0 || currtDate.compareTo(birth) < 0){
            	return false;
            }
            Date birthDate = sdf.parse(birth);
            if (!birth.equals(sdf.format(birthDate)))
                return false;
        }
        catch (ParseException e)
        {
            return false;
        }
        return true;
    }
	
	public static void main(String[] args) {
		//820000198306060102
//		getBirthDate("81000020180101990x", "645");
		PrintLogUtil.println(isHMTValid("810000199104010016"));
		PrintLogUtil.println(isHMTValid("820000199805010142"));
	}
	
    private static boolean validParityBit(String id)
    {
        char[] cs = id.toUpperCase().toCharArray();
        int power = 0;
        for (int i = 0; i < cs.length; i++)
        {
            //最后一位可以是X
            if (i == cs.length - 1 && cs[i] == 'X')
                break;

            // 非数字
            if (cs[i] < '0' || cs[i] > '9')
                return false;

            // 加权求和
            if (i < cs.length - 1)
            {
                power += (cs[i] - '0') * POWER[i];
            }
        }
        return PARITYBIT[power % 11] == cs[cs.length - 1];
    }
}
