package com.fulan.core.base.util;


import org.apache.commons.lang3.StringUtils;

import java.io.UnsupportedEncodingException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;


public class CheckIDCard {
 
	private static String reg = "^[1-9]\\d{7}((0\\d)|(1[0-2]))(([0|1|2]\\d)|3[0-1])\\d{3}$";
	private static String reg18 = "(^[1-9]\\d{5}(18|19|([23]\\d))\\d{2}((0[1-9])|(10|11|12))(([0-2][1-9])|10|20|30|31)\\d{3}[0-9Xx]$)|(^[1-9]\\d{7}((0\\d)|(1[0-2]))(([0|1|2]\\d)|3[0-1])\\d{3}$)";
    /**
     * @param pid
     * @return
     */
	public static String evaluate(String pid){
		String id_18 = null;
        String newid = null;
        if (StringUtils.isNotBlank(pid)){
            id_18 = pid;
            if(!isContainChinese(id_18)){
                if(id_18.length() == 15){
                    id_18 = get18Ic(pid);
                }
            }else {
                try {
                    byte[] type = id_18.getBytes("UTF-8");
                    newid = new String(type,"UTF-8");
                    return newid;
                } catch (UnsupportedEncodingException e) {
                    PrintLogUtil.println(e.getStackTrace());
                }
            }
        }
        return  id_18;
	}

    /**
     * @param identityCard
     * @return
     */
    public static String get18Ic(String identityCard) {
        /**
         * У��ʮ�����֤�Ƿ�Ϸ�,���Ϸ�ԭ������
         */
        //begin
        Pattern p = Pattern.compile(reg);
        Matcher matcher = p.matcher(identityCard);
        if(!matcher.matches()){
            return identityCard;
        }
        //end
        String retId = "";
        String id17 = "";
        int sum = 0;
        int y = 0;
        // ���������ż�Ȩ���ӣ�weight factor��
        int[] wf = { 7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2 };
        // ����������У���루check code��
        String[] cc = { "1", "0", "X", "9", "8", "7", "6", "5", "4", "3", "2" };
        if (identityCard.length() != 15) {
            return identityCard;
        }
        // ������λ��19
        id17 = identityCard.substring(0, 6) + "19" + identityCard.substring(6);
        // ʮ��λ���ֱ������Ȩ���
       /* for (int i = 0; i < 17; i++) {
            sum = sum + Integer.valueOf(id17.substring(i, i + 1)) * wf[i];
        }*/
        char[] cs = id17.toUpperCase().toCharArray();
        sum = (cs[0] - '0') * wf[0]+(cs[1] - '0') * wf[1]+(cs[2] - '0') * wf[2]
     		   +(cs[3] - '0') * wf[3] +(cs[4] - '0') * wf[4]+(cs[5] - '0') * wf[5]
     		   +(cs[6] - '0') * wf[6] +(cs[7] - '0') * wf[7]+(cs[8] - '0') * wf[8]
     		   +(cs[9] - '0') * wf[9] +(cs[10] - '0') * wf[10]+(cs[11] - '0') * wf[11]
     		  +(cs[12] - '0') * wf[12]+(cs[13] - '0') * wf[13]+(cs[14] - '0') * wf[14]
     		  +(cs[15] - '0') * wf[15]+(cs[16] - '0') * wf[16];
        // ����ģ
        y = sum % 11;
        // ͨ��ģ�õ���Ӧ��У���� cc[y]
        retId = id17 + cc[y];

        return retId;
    }
    
    /**
     * 判断是否是身份证类型
     * @return
     */
    public static boolean isIdentityCard(String identityCard){
    	 Pattern p = Pattern.compile(reg18);
         Matcher matcher = p.matcher(identityCard);
         if(!matcher.matches()){
             return false;
         }
         return true;
    }


    public static boolean isContainChinese(String str) {
        Pattern p = Pattern.compile("[\u4e00-\u9fa5]");
        Matcher m = p.matcher(str);
        if (m.find()) {
            return true;
        }
        return false;
    }
}
