package com.fulan.core.base.constants;


import com.fulan.core.base.util.PrintLogUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;


public class SysConstants {
	protected static Logger logger = LoggerFactory.getLogger(SysConstants.class);
    static Properties properties = new Properties();
    static{
    		init("config/constants/sys_constants.properties");
    }

	/**
	 * 静态读入属性文件到Properties properties变量中
	 * @param propertyFileName
	 */
    private static void init(String propertyFileName) {
        InputStream in = null;
        try {
            in = SysConstants.class.getClassLoader().getResourceAsStream(propertyFileName);
            if (in != null)
            	properties.load(in);
        } catch (IOException e) {
            logger.error("load " + propertyFileName + " into Constants error!");
        }
        finally {
            if (in != null) {
                try {
                    in.close();
                } catch (IOException e) {
                    logger.error("close " + propertyFileName + " error!");
                }
            }
        }
    }

    /**
     * 封装了Properties类的getProperty函数,使p变量对子类透明.
     *
     * @param key          property key.
     * @param defaultValue 当使用property key在properties中取不到值时的默认值.
     * @return java.lang.String key对应的值
     */
    public static String getProperty(String key, String defaultValue) {
        return properties.getProperty(key, defaultValue);
    }
    
    public static String getProperty(String key) {
        return getProperty(key, "");
    }
    
    public static void main(String[] args) {
		PrintLogUtil.println(SysConstants.getProperty("dave"));
	}
}
