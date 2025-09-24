package com.fulan.core.base.util;

import java.io.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;


import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;



/**
 * 
 * MD5加密工具(是基于hash算法实现,不可逆)
 * 
 * @Md5Utils
 */
public class Md5Utils {
	private static Logger logger = LoggerFactory.getLogger(Md5Utils.class);
    private static  final String SSTR = "M"+"D"+"5";

	/**
	 * 
	 * 
	 * @param source
	 *            需要加密的原字符串
	 * @param encoding
	 *            指定编码类型
	 * @param uppercase
	 *            是否转为大写字符串
	 * @return
	 */
	public static String MD5Encode(String source, String encoding, boolean uppercase) {
		String result = null;
		try {
			result = source;
			// 获得MD5摘要对象
			MessageDigest messageDigest = MessageDigest.getInstance(SSTR);
			// 使用指定的字节数组更新摘要信息
			messageDigest.update(result.getBytes(encoding));
			// messageDigest.digest()获得16位长度
			result = byteToHexString(messageDigest.digest());

		} catch (Exception e) {
			logger.error(e.getMessage(), e);
		}
		return uppercase ? result.toUpperCase() : result;
	}

	/**
	 * 转换byte到16进制
	 * 要转换的byte
	 * @return 16进制对应的字符
	 */
	private static String byteToHexString(byte[] bytes) {
		StringBuffer md5str = new StringBuffer();
		// 把数组每一字节换成16进制连成md5字符串
		int digital;
		for (int i = 0; i < bytes.length; i++) {
			digital = bytes[i];

			if (digital < 0) {
				digital += 256;
			}
			if (digital < 16) {
				md5str.append("0");
			}
			md5str.append(Integer.toHexString(digital));
		}
		return md5str.toString().toLowerCase();
	}

	/**
	 * 获取byte[]的md5值
	 * 
	 * @param bytes
	 *            byte[]
	 * @return md5
	 * @throws Exception
	 */
	public static byte[] md5(byte[] bytes)  {
		MessageDigest md;
		try {
			md = MessageDigest.getInstance(SSTR);
		} catch (NoSuchAlgorithmException e) {
			throw new RuntimeException(e);
		}
		md.update(bytes);
		return md.digest();
	}

	/**
	 * 获取字符串md5值 默认UTF-8编码
	 * 
	 * @param msg
	 * @return md5
	 * @throws Exception
	 */
	public static String md5(String msg)  {
		if (msg == null) {
			msg = "";
		}
		byte[] byteResult;
		try {
			byteResult = md5(msg.getBytes("UTF-8"));
		} catch (UnsupportedEncodingException e) {
			throw new RuntimeException(e);
		}
		return Md5Utils.byteToHexString(byteResult);
	}

	public static String getMd5Pri(String[] cols) {
		String key = StringUtils.join(cols, "");
		return Md5Utils.md5(key).substring(0, 6);
	}
	
	public static void main(String[] args){
	/*	try {
			BufferedReader bufferedReader = new BufferedReader(new FileReader("C:\\Users\\Lenovo\\Desktop\\1.txt"));
			String line = null;
			while ((line = bufferedReader.readLine()) != null){
				//String[] split = line.split("\t");
				//String[] strings = Arrays.copyOfRange(split, 2, 3);
				System.out.println(Md5Utils.getMd5Pri(new String[]{line}) + "|" + line);
			}
            bufferedReader.close();
		} catch (FileNotFoundException e) {
			e.printStackTrace();
		} catch (IOException e) {
			e.printStackTrace();
		}
		*/
		System.out.println(Md5Utils.getMd5Pri(new String[]{"32012385"}));



	}


}
