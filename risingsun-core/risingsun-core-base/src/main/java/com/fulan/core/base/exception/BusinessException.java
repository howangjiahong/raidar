package com.fulan.core.base.exception;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.support.ReloadableResourceBundleMessageSource;
import java.io.Serializable;
import java.util.MissingResourceException;
import org.apache.commons.lang3.exception.ExceptionUtils;

public class BusinessException extends RuntimeException implements Serializable {
	private static Logger logger = LoggerFactory.getLogger(BusinessException.class);
    /**
     * 错误代码,默认为未知错误
     */
    private String errorCode = "UNKNOW_ERROR";

    /**
     * 错误信息中的参数
     */
    private transient Object[] errorArgs = null;

    /**
     * 错误信息的i18n ResourceBundle.
     * 默认Properties文件名定义于
     */
    static private ReloadableResourceBundleMessageSource messageResource;
    static{
        messageResource = new ReloadableResourceBundleMessageSource();
        messageResource.setBasenames(Constants.I18N_EXCEPTION_ADDR);
    }

    public BusinessException(String errorCode, Object[] errorArgs) {
        if(StringHelper.isNotEmpty(errorCode)){
            this.errorCode = errorCode;
        }
        this.errorArgs = errorArgs;
    }

    public BusinessException(String errorCode, Object[] errorArgs, Throwable cause) {
        super(cause);
        if(cause!=null){
        	 String str=ExceptionUtils.getStackTrace(cause);
             PrintLogUtil.println(str);
        }
        if(StringHelper.isNotEmpty(errorCode)){
            this.errorCode = errorCode;
        }
        this.errorArgs = errorArgs;
    }

    /*
     * 获得出错信息.
     * 读取i18N properties文件中Error Code对应的message,并组合参数获得i18n的出错信息
     * @see java.lang.Throwable#getMessage()
     */
    public String getMessage() {
        String message;
        try {
            message = messageResource.getMessage(errorCode, errorArgs, LocaleContextHolder.getLocale());
        }
        catch (MissingResourceException mse) {
        	PrintLogUtil.println(BusinessException.getErrorMessage(mse));
            //logger.error(mse.getMessage(), mse);;
            message = "ErrorCode is 1: " + errorCode + ", but can't get the message of the Error Code";
        }catch(Throwable t){
            //logger.warn(t.getMessage());
        	t.printStackTrace();
            message = "ErrorCode is 2: " + errorCode + ", but can't get the message of the Error Code";
        }

        return message+", Error Code is 3: " + errorCode;

    }


    public String getErrorCode() {
        return errorCode;
    }

    public Object[] getErrorArgs() {
        return errorArgs;
    }

    public void setErrorArgs(Object[] errorArgs) {
        this.errorArgs = errorArgs;
    }

    public static String getStackTrace(Throwable aThrowable) {
        return getErrorMessage((Exception) aThrowable);
    }

    public static String getErrorMessage(Exception e){
    	String str=ExceptionUtils.getStackTrace(e);
    	/**
    	 * 异常输出
    	 */
    	PrintLogUtil.println(str);
    	
    	str = str.replaceAll("\r|\n", "-");
		str = str.replaceAll("\\s", "-");
//		if(str.length()>600){
//			str=str.substring(0, 600);
//		}
		return str;
    }
   
  
    public String getErrorArgsInfo(){
    	if(this.errorArgs!=null){
    		StringBuffer sb=new StringBuffer("");
    		for(Object o:errorArgs){
    			sb.append(o.toString());
    			sb.append("-");
    		}
    		return sb.toString();
    	}
    	return "";
    }
}
