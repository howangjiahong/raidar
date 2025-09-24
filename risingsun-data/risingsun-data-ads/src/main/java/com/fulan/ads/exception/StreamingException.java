package com.fulan.ads.exception;

/**
 * @Author Yunxuan.Fan
 * @Description // definition of stream computing exception
 * @Date 18:45 2020/8/26
 * @Param
 * @return
 **/
public class StreamingException extends RuntimeException {

  /**
	 * 
	 */
	private static final long serialVersionUID = 1L;

public StreamingException() {
    super();
  }

  public StreamingException(String message) {
    super(message);
  }

  public StreamingException(String message, Throwable cause) {
    super(message, cause);
  }

  public StreamingException(Throwable cause) {
    super(cause);
  }

  public StreamingException(String message, Throwable cause, boolean enableSuppression,
                            boolean writableStackTrace) {
    super(message, cause, enableSuppression, writableStackTrace);
  }
}
